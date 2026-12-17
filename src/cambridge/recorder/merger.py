"""Timestamp-aligned MCAP merger for combining multi-host and ROS 2 recordings.

Supports both single-process streaming merge and parallel time-sliced multi-process
merging with zero-recompression binary chunk stitching.
"""

from __future__ import annotations

import heapq
import json
import multiprocessing
import os
import shutil
import struct
import tempfile
import threading
import zlib
from collections.abc import Callable, Iterator
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from mcap.data_stream import RecordBuilder
from mcap.exceptions import UnsupportedCompressionError
from mcap.opcode import Opcode
from mcap.reader import make_reader
from mcap.records import (
    MESSAGE_FIELDS_SIZE,
    MESSAGE_RECORD,
    Channel,
    ChunkIndex,
    DataEnd,
    Footer,
    Header,
    Message,
    MessageIndex,
    Metadata,
    MetadataIndex,
    Schema,
    Statistics,
    SummaryOffset,
)
from mcap.stream_reader import StreamReader
from mcap.writer import MCAP0_MAGIC, CompressionType, Writer

from cambridge.recorder.ros2_metadata import write_ros2_bag_metadata

try:
    import lz4.frame  # type: ignore[import-untyped]
except ImportError:
    lz4 = None  # type: ignore[assignment]

try:
    import zstandard
except ImportError:
    zstandard = None  # type: ignore[assignment]

_COMPRESSION_MAP = {
    "none": CompressionType.NONE,
    "lz4": CompressionType.LZ4,
    "zstd": CompressionType.ZSTD,
}
_OPCODE_MESSAGE = int(Opcode.MESSAGE)
_MERGER_LIBRARY = "cambridge-merger-0.1.0"
_COPY_BUF_BYTES = 4 * 1024 * 1024  # 4 MiB copy buffer for chunk stitching


def expand_mcap_inputs(
    inputs: list[str | Path],
    exclude: str | Path | None = None,
) -> list[Path]:
    """Expand files and directories into a deduplicated, name-sorted list of .mcap paths."""
    exclude_resolved = Path(exclude).resolve() if exclude is not None else None
    found: list[Path] = []
    seen: set[Path] = set()

    for raw in inputs:
        p = Path(raw)
        if p.is_dir():
            candidates = [
                c
                for c in sorted(p.rglob("*.mcap"), key=lambda x: str(x))
                if not any(part.startswith(".") for part in c.relative_to(p).parts)
            ]
        else:
            candidates = [] if p.name.startswith("._") else [p]
        for c in candidates:
            resolved = c.resolve()
            if exclude_resolved is not None and resolved == exclude_resolved:
                continue
            if resolved not in seen:
                seen.add(resolved)
                found.append(c)

    return sorted(found, key=lambda x: x.name)


@dataclass(slots=True)
class McapHealth:
    """Health inspection result for a single MCAP file."""

    path: Path
    size_bytes: int
    status: Literal["valid", "empty", "corrupted"]
    message_count: int = 0
    error: str | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "path": str(self.path),
            "size_bytes": self.size_bytes,
            "status": self.status,
            "message_count": self.message_count,
            "error": self.error,
        }


def inspect_mcap_health(path: str | Path) -> McapHealth:
    """Quickly verify whether an MCAP file is valid, empty, or truncated/corrupted."""
    p = Path(path)
    try:
        size_bytes = p.stat().st_size
    except OSError as exc:
        return McapHealth(
            path=p,
            size_bytes=0,
            status="corrupted",
            error=f"{type(exc).__name__}: {exc}",
        )

    if size_bytes == 0:
        return McapHealth(
            path=p,
            size_bytes=0,
            status="empty",
            error="Empty file (0 bytes)",
        )

    try:
        with p.open("rb") as f:
            reader = make_reader(f)
            reader.get_header()
            summary = reader.get_summary()
    except Exception as exc:
        return McapHealth(
            path=p,
            size_bytes=size_bytes,
            status="corrupted",
            error=f"{type(exc).__name__}: {exc}",
        )

    if summary is None or summary.statistics is None:
        return McapHealth(
            path=p,
            size_bytes=size_bytes,
            status="corrupted",
            error="Missing MCAP summary/footer (likely truncated)",
        )

    return McapHealth(
        path=p,
        size_bytes=size_bytes,
        status="valid",
        message_count=int(summary.statistics.message_count),
    )


def _count_recoverable_messages(src_path: Path) -> int:
    """Read-only pass to count intact messages recoverable from a truncated MCAP."""
    channel_ids: set[int] = set()
    count = 0
    try:
        with src_path.open("rb") as f:
            sr = StreamReader(f, validate_crcs=True)
            for rec in sr.records:
                if isinstance(rec, Channel):
                    channel_ids.add(rec.id)
                elif isinstance(rec, Message) and rec.channel_id in channel_ids:
                    count += 1
    except Exception:
        pass
    return count


def recover_mcap_file(
    src_path: str | Path,
    dst_path: str | Path | None = None,
    *,
    compression: str = "none",
    chunk_size: int = 1024 * 1024,
) -> int:
    """Salvage intact messages from a truncated/unfinalized MCAP into a valid MCAP file.

    When `dst_path` is None, atomically replaces `src_path` in-place if at least one
    message was recovered. Returns the number of messages recovered (0 means `dst_path`
    was not written and `src_path` was left untouched).
    """
    src = Path(src_path)
    target = Path(dst_path) if dst_path is not None else src
    target.parent.mkdir(parents=True, exist_ok=True)
    comp_type = _validate_compression(compression)

    tmp_fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target.stem}_recover_",
        suffix=".mcap.tmp",
        dir=str(target.parent),
    )
    os.close(tmp_fd)
    tmp_path = Path(tmp_name)

    recovered_messages = 0
    started = False
    schema_id_map: dict[int, int] = {}
    channel_id_map: dict[int, int] = {}

    try:
        with src.open("rb") as in_f, tmp_path.open("wb") as out_f:
            writer = Writer(out_f, chunk_size=chunk_size, compression=comp_type)
            sr = StreamReader(in_f, validate_crcs=True)

            def _ensure_started(profile: str = "ros2", library: str = _MERGER_LIBRARY) -> None:
                nonlocal started
                if not started:
                    writer.start(profile=profile, library=library)
                    started = True

            try:
                for rec in sr.records:
                    if isinstance(rec, Header):
                        _ensure_started(
                            profile=rec.profile or "ros2",
                            library=rec.library or _MERGER_LIBRARY,
                        )
                    elif isinstance(rec, Schema):
                        _ensure_started()
                        if rec.id not in schema_id_map:
                            schema_id_map[rec.id] = writer.register_schema(
                                name=rec.name,
                                encoding=rec.encoding,
                                data=rec.data,
                            )
                    elif isinstance(rec, Channel):
                        _ensure_started()
                        if rec.id not in channel_id_map:
                            out_schema_id = (
                                schema_id_map.get(rec.schema_id, 0) if rec.schema_id != 0 else 0
                            )
                            channel_id_map[rec.id] = writer.register_channel(
                                schema_id=out_schema_id,
                                topic=rec.topic,
                                message_encoding=rec.message_encoding,
                                metadata=dict(rec.metadata),
                            )
                    elif isinstance(rec, Metadata):
                        _ensure_started()
                        writer.add_metadata(name=rec.name, data=dict(rec.metadata))
                    elif isinstance(rec, Message):
                        out_chan_id = channel_id_map.get(rec.channel_id)
                        if out_chan_id is not None:
                            writer.add_message(
                                channel_id=out_chan_id,
                                log_time=rec.log_time,
                                data=rec.data,
                                publish_time=rec.publish_time,
                                sequence=rec.sequence,
                            )
                            recovered_messages += 1
            except Exception:
                # Truncated tail, EOF, CRC error, or invalid record length: stop salvaging here.
                pass

            if started and recovered_messages > 0:
                writer.finish()

        if recovered_messages == 0:
            tmp_path.unlink(missing_ok=True)
            return 0

        health = inspect_mcap_health(tmp_path)
        if health.status != "valid":
            tmp_path.unlink(missing_ok=True)
            return 0

        os.replace(tmp_path, target)
        return recovered_messages
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def clean_mcap_files(
    inputs: list[str | Path],
    *,
    recover: bool = True,
    delete_unrecoverable: bool = True,
    dry_run: bool = False,
    compression: str = "none",
) -> dict[str, object]:
    """Scan MCAP inputs, optionally repairing truncated files and deleting unrecoverable ones."""
    paths = expand_mcap_inputs(inputs)
    valid_count = 0
    repaired: list[dict[str, object]] = []
    deleted: list[dict[str, object]] = []
    unrecoverable: list[dict[str, object]] = []

    for p in paths:
        health = inspect_mcap_health(p)
        if health.status == "valid":
            valid_count += 1
            continue

        if health.status == "corrupted" and recover:
            if dry_run:
                recoverable = _count_recoverable_messages(p)
            else:
                recoverable = recover_mcap_file(p, compression=compression)
            if recoverable > 0:
                repaired.append(
                    {
                        "path": str(p),
                        "messages": recoverable,
                        "original_size_bytes": health.size_bytes,
                    }
                )
                continue

        entry = {
            "path": str(p),
            "status": health.status,
            "size_bytes": health.size_bytes,
            "reason": health.error or health.status,
        }
        if delete_unrecoverable:
            if not dry_run:
                p.unlink(missing_ok=True)
            deleted.append(entry)
        else:
            unrecoverable.append(entry)

    return {
        "total_scanned": len(paths),
        "valid_count": valid_count,
        "repaired": repaired,
        "deleted": deleted,
        "unrecoverable": unrecoverable,
        "dry_run": dry_run,
    }


def _validate_compression(compression: str) -> CompressionType:
    comp = _COMPRESSION_MAP.get(compression, CompressionType.NONE)
    if comp == CompressionType.LZ4 and lz4 is None:
        raise UnsupportedCompressionError("lz4")
    if comp == CompressionType.ZSTD and zstandard is None:
        raise UnsupportedCompressionError("zstandard")
    return comp


@dataclass
class _SourceScan:
    src_idx: int
    path: str
    offset_ns: int
    raw_start_ns: int
    raw_end_ns: int
    message_count: int
    chan_id_map: dict[int, int]  # source channel_id -> global channel_id
    chunk_spans: list[tuple[int, int, int]]  # (adj_start_ns, adj_end_ns, weight)


@dataclass
class _MergeSliceJob:
    slice_index: int
    out_chunks_path: str
    sources: list[tuple[str, int, dict[int, int]]]  # (path, offset_ns, src_ch -> global_ch)
    adj_start_ns: int | None  # inclusive; None means -inf
    adj_end_ns: int | None  # exclusive; None means +inf
    compression: str
    chunk_size: int
    progress_stride: int


@dataclass
class _RawChunkMeta:
    message_start_time: int
    message_end_time: int
    rel_chunk_offset: int
    chunk_length: int
    rel_message_index_offsets: dict[int, int]
    message_index_length: int
    compression: str
    compressed_size: int
    uncompressed_size: int


@dataclass
class _MergeSliceResult:
    slice_index: int
    out_chunks_path: str
    chunk_metas: list[_RawChunkMeta]
    channel_counts: dict[int, int]
    message_count: int
    min_log_time: int | None
    max_log_time: int | None


def _compute_time_splits(
    scans: list[_SourceScan],
    global_start_ns: int,
    global_end_ns: int,
    num_slices: int,
) -> list[int]:
    """Compute up to `num_slices - 1` strictly increasing split timestamps in (start, end]."""
    if num_slices <= 1 or global_end_ns <= global_start_ns:
        return []

    # Try byte-weighted chunk-midpoint quantiles first so slices stay balanced across gaps.
    weighted_chunks: list[tuple[int, int, int]] = []
    for scan in scans:
        weighted_chunks.extend(scan.chunk_spans)

    splits: list[int] = []
    if len(weighted_chunks) >= num_slices:
        weighted_chunks.sort(key=lambda x: ((x[0] + x[1]) // 2, x[0]))
        total_weight = sum(w for _s, _e, w in weighted_chunks)
        if total_weight > 0:
            cum = 0
            chunk_idx = 0
            n_chunks = len(weighted_chunks)
            for i in range(1, num_slices):
                target = (total_weight * i) / num_slices
                while chunk_idx < n_chunks - 1 and (cum + weighted_chunks[chunk_idx][2]) < target:
                    cum += weighted_chunks[chunk_idx][2]
                    chunk_idx += 1
                c_start, c_end, _w = weighted_chunks[chunk_idx]
                cand = c_start if c_start > global_start_ns else (c_start + c_end) // 2
                if global_start_ns < cand <= global_end_ns:
                    splits.append(cand)
            splits = sorted(set(splits))

    # Fall back to uniform time splits if chunks were too coarse to produce enough splits.
    if len(splits) < num_slices - 1:
        span = global_end_ns - global_start_ns
        uniform: list[int] = []
        for i in range(1, num_slices):
            cand = global_start_ns + int(round((span * i) / num_slices))
            if global_start_ns < cand <= global_end_ns:
                uniform.append(cand)
        uniform = sorted(set(uniform))
        if len(uniform) > len(splits):
            splits = uniform

    return splits


def _merge_slice_worker(job: _MergeSliceJob, progress_queue: Any = None) -> _MergeSliceResult:
    """Merge a disjoint [adj_start_ns, adj_end_ns) window into raw MCAP Chunk+MessageIndex bytes."""
    comp_type = _validate_compression(job.compression)
    zstd_compressor = zstandard.ZstdCompressor() if comp_type == CompressionType.ZSTD else None

    open_files = []
    iterators: list[Iterator[tuple[Any, Any, Any]]] = []
    src_paths: list[str] = []
    src_offsets: list[int] = []
    src_chan_maps: list[dict[int, int]] = []
    # Heap items: (adj_log_time, src_idx, msg_counter, out_chan_id, message)
    heap: list[tuple[int, int, int, int, Any]] = []

    chunk_buf = bytearray()
    chunk_msg_indices: dict[int, list[tuple[int, int]]] = {}
    chunk_num_msgs = 0
    chunk_start_time = 0
    chunk_end_time = 0

    chunk_metas: list[_RawChunkMeta] = []
    channel_counts: dict[int, int] = {}
    total_messages = 0
    min_log_time: int | None = None
    max_log_time: int | None = None
    unflushed_progress = 0

    def _flush_chunk(out_f: Any) -> None:
        nonlocal chunk_num_msgs, chunk_start_time, chunk_end_time
        if chunk_num_msgs == 0:
            return

        uncompressed_size = len(chunk_buf)
        uncompressed_crc = zlib.crc32(chunk_buf)
        if comp_type == CompressionType.LZ4:
            comp_name = "lz4"
            compressed_data: bytes | bytearray = lz4.frame.compress(chunk_buf)
        elif comp_type == CompressionType.ZSTD:
            assert zstd_compressor is not None
            comp_name = "zstd"
            compressed_data = zstd_compressor.compress(chunk_buf)
        else:
            comp_name = ""
            compressed_data = chunk_buf

        rel_chunk_offset = out_f.tell()
        comp_bytes = comp_name.encode()
        header_length = 8 + 8 + 8 + 4 + 4 + len(comp_bytes) + 8
        rb = RecordBuilder()
        rb.write(struct.pack("<BQ", int(Opcode.CHUNK), header_length + len(compressed_data)))
        rb.write8(chunk_start_time)
        rb.write8(chunk_end_time)
        rb.write8(uncompressed_size)
        rb.write4(uncompressed_crc)
        rb.write4(len(comp_bytes))
        rb.write(comp_bytes)
        rb.write8(len(compressed_data))
        chunk_header_bytes = rb.end()
        chunk_length = len(chunk_header_bytes) + len(compressed_data)
        out_f.write(chunk_header_bytes)
        out_f.write(compressed_data)

        rel_msg_idx_start = out_f.tell()
        idx_rb = RecordBuilder()
        rel_msg_idx_offsets: dict[int, int] = {}
        for ch_id, records in chunk_msg_indices.items():
            rel_msg_idx_offsets[ch_id] = rel_msg_idx_start + idx_rb.count
            MessageIndex(channel_id=ch_id, records=records).write(idx_rb)
        idx_bytes = idx_rb.end()
        out_f.write(idx_bytes)

        chunk_metas.append(
            _RawChunkMeta(
                message_start_time=chunk_start_time,
                message_end_time=chunk_end_time,
                rel_chunk_offset=rel_chunk_offset,
                chunk_length=chunk_length,
                rel_message_index_offsets=rel_msg_idx_offsets,
                message_index_length=len(idx_bytes),
                compression=comp_name,
                compressed_size=len(compressed_data),
                uncompressed_size=uncompressed_size,
            )
        )

        chunk_buf.clear()
        chunk_msg_indices.clear()
        chunk_num_msgs = 0
        chunk_start_time = 0
        chunk_end_time = 0

    try:
        for local_idx, (src_path_str, offset_ns, chan_map) in enumerate(job.sources):
            f = Path(src_path_str).open("rb")
            open_files.append(f)
            try:
                reader = make_reader(f)
                raw_start = (job.adj_start_ns - offset_ns) if job.adj_start_ns is not None else None
                raw_end = (job.adj_end_ns - offset_ns) if job.adj_end_ns is not None else None
                it = reader.iter_messages(starting_at=raw_start, ending_before=raw_end)
                first = next(it, None)
            except Exception as exc:
                raise RuntimeError(
                    f"Corrupted or truncated MCAP file '{src_path_str}': "
                    f"{type(exc).__name__}: {exc}"
                ) from exc
            iterators.append(it)
            src_paths.append(src_path_str)
            src_offsets.append(offset_ns)
            src_chan_maps.append(chan_map)
            if first is not None:
                _s, _c, msg = first
                out_ch = chan_map[msg.channel_id]
                heapq.heappush(heap, (msg.log_time + offset_ns, local_idx, 0, out_ch, msg))

        counters = [0] * len(job.sources)
        with Path(job.out_chunks_path).open("wb") as out_f:
            while heap:
                adj_log_time, local_idx, _cnt, out_chan_id, msg = heapq.heappop(heap)
                offset_ns = src_offsets[local_idx]
                adj_pub_time = msg.publish_time + offset_ns
                data = msg.data

                if chunk_num_msgs == 0:
                    chunk_start_time = adj_log_time
                    chunk_end_time = adj_log_time
                else:
                    if adj_log_time < chunk_start_time:
                        chunk_start_time = adj_log_time
                    if adj_log_time > chunk_end_time:
                        chunk_end_time = adj_log_time

                rec_list = chunk_msg_indices.get(out_chan_id)
                if rec_list is None:
                    rec_list = []
                    chunk_msg_indices[out_chan_id] = rec_list
                rec_list.append((adj_log_time, len(chunk_buf)))

                chunk_buf += MESSAGE_RECORD.pack(
                    _OPCODE_MESSAGE,
                    MESSAGE_FIELDS_SIZE + memoryview(data).nbytes,
                    out_chan_id,
                    msg.sequence,
                    adj_log_time,
                    adj_pub_time,
                )
                chunk_buf += data
                chunk_num_msgs += 1

                if len(chunk_buf) > job.chunk_size:
                    _flush_chunk(out_f)

                channel_counts[out_chan_id] = channel_counts.get(out_chan_id, 0) + 1
                total_messages += 1
                if min_log_time is None or adj_log_time < min_log_time:
                    min_log_time = adj_log_time
                if max_log_time is None or adj_log_time > max_log_time:
                    max_log_time = adj_log_time

                unflushed_progress += 1
                if progress_queue is not None and unflushed_progress >= job.progress_stride:
                    progress_queue.put(unflushed_progress)
                    unflushed_progress = 0

                try:
                    nxt = next(iterators[local_idx], None)
                except Exception as exc:
                    raise RuntimeError(
                        f"Corrupted or truncated MCAP file '{src_paths[local_idx]}': "
                        f"{type(exc).__name__}: {exc}"
                    ) from exc
                if nxt is not None:
                    counters[local_idx] += 1
                    _ns, _nc, n_msg = nxt
                    n_out_ch = src_chan_maps[local_idx][n_msg.channel_id]
                    heapq.heappush(
                        heap,
                        (
                            n_msg.log_time + offset_ns,
                            local_idx,
                            counters[local_idx],
                            n_out_ch,
                            n_msg,
                        ),
                    )

            _flush_chunk(out_f)
    finally:
        for f in open_files:
            f.close()
        if progress_queue is not None and unflushed_progress > 0:
            progress_queue.put(unflushed_progress)

    return _MergeSliceResult(
        slice_index=job.slice_index,
        out_chunks_path=job.out_chunks_path,
        chunk_metas=chunk_metas,
        channel_counts=channel_counts,
        message_count=total_messages,
        min_log_time=min_log_time,
        max_log_time=max_log_time,
    )


def _stitch_merged_mcap(
    output_path: Path,
    input_paths: list[str | Path],
    schemas: dict[int, Schema],
    channels: dict[int, Channel],
    slice_results: list[_MergeSliceResult],
    on_write_progress: Callable[[int, int], None] | None = None,
) -> tuple[int, dict[str, int]]:
    """Stitch worker-built raw Chunk+MessageIndex files into one spec-valid indexed MCAP."""
    ordered = sorted(slice_results, key=lambda r: r.slice_index)

    combined_channel_counts: dict[int, int] = {}
    total_messages = 0
    min_log_time: int | None = None
    max_log_time: int | None = None
    for res in ordered:
        total_messages += res.message_count
        for ch_id, cnt in res.channel_counts.items():
            combined_channel_counts[ch_id] = combined_channel_counts.get(ch_id, 0) + cnt
        if res.min_log_time is not None and (
            min_log_time is None or res.min_log_time < min_log_time
        ):
            min_log_time = res.min_log_time
        if res.max_log_time is not None and (
            max_log_time is None or res.max_log_time > max_log_time
        ):
            max_log_time = res.max_log_time

    # Only include channels (and their referenced schemas) that actually have messages.
    active_channels: list[Channel] = [
        ch for ch_id, ch in channels.items() if combined_channel_counts.get(ch_id, 0) > 0
    ]
    used_schema_ids = {ch.schema_id for ch in active_channels if ch.schema_id != 0}
    active_schemas: list[Schema] = [s for sid, s in schemas.items() if sid in used_schema_ids]

    topic_counts: dict[str, int] = {}
    for ch in active_channels:
        cnt = combined_channel_counts[ch.id]
        topic_counts[ch.topic] = topic_counts.get(ch.topic, 0) + cnt

    chunk_indices: list[ChunkIndex] = []
    metadata_indexes: list[MetadataIndex] = []

    total_chunk_bytes = sum(
        Path(res.out_chunks_path).stat().st_size for res in ordered if res.chunk_metas
    )
    bytes_copied = 0
    if on_write_progress is not None:
        on_write_progress(0, total_chunk_bytes)

    with output_path.open("wb") as out_f:
        out_f.write(MCAP0_MAGIC)
        rb = RecordBuilder()
        Header(profile="ros2", library=_MERGER_LIBRARY).write(rb)
        for schema in active_schemas:
            schema.write(rb)
        for channel in active_channels:
            channel.write(rb)
        out_f.write(rb.end())

        for res in ordered:
            if not res.chunk_metas:
                continue
            base_offset = out_f.tell()
            with Path(res.out_chunks_path).open("rb") as chunk_f:
                while True:
                    buf = chunk_f.read(_COPY_BUF_BYTES)
                    if not buf:
                        break
                    out_f.write(buf)
                    bytes_copied += len(buf)
                    if on_write_progress is not None:
                        on_write_progress(bytes_copied, total_chunk_bytes)
            for cm in res.chunk_metas:
                chunk_indices.append(
                    ChunkIndex(
                        message_start_time=cm.message_start_time,
                        message_end_time=cm.message_end_time,
                        chunk_start_offset=base_offset + cm.rel_chunk_offset,
                        chunk_length=cm.chunk_length,
                        message_index_offsets={
                            ch_id: base_offset + rel_off
                            for ch_id, rel_off in cm.rel_message_index_offsets.items()
                        },
                        message_index_length=cm.message_index_length,
                        compression=cm.compression,
                        compressed_size=cm.compressed_size,
                        uncompressed_size=cm.uncompressed_size,
                    )
                )

        # Write cambridge_merge metadata record
        meta_offset = out_f.tell()
        meta_rb = RecordBuilder()
        Metadata(
            name="cambridge_merge",
            metadata={
                "sources": json.dumps([str(p) for p in input_paths]),
                "topic_counts": json.dumps(topic_counts),
                "total_messages": str(total_messages),
            },
        ).write(meta_rb)
        meta_bytes = meta_rb.end()
        out_f.write(meta_bytes)
        metadata_indexes.append(
            MetadataIndex(
                offset=meta_offset,
                length=len(meta_bytes),
                name="cambridge_merge",
            )
        )

        # End of data section
        end_rb = RecordBuilder()
        DataEnd(data_section_crc=0).write(end_rb)
        out_f.write(end_rb.end())

        # Summary section
        summary_start = out_f.tell()
        summary_builder = RecordBuilder()
        summary_offsets: list[SummaryOffset] = []

        group_start = summary_builder.count
        for schema in active_schemas:
            schema.write(summary_builder)
        summary_offsets.append(
            SummaryOffset(
                group_opcode=int(Opcode.SCHEMA),
                group_start=summary_start + group_start,
                group_length=summary_builder.count - group_start,
            )
        )

        group_start = summary_builder.count
        for channel in active_channels:
            channel.write(summary_builder)
        summary_offsets.append(
            SummaryOffset(
                group_opcode=int(Opcode.CHANNEL),
                group_start=summary_start + group_start,
                group_length=summary_builder.count - group_start,
            )
        )

        stats = Statistics(
            message_count=total_messages,
            schema_count=len(active_schemas),
            channel_count=len(active_channels),
            attachment_count=0,
            metadata_count=len(metadata_indexes),
            chunk_count=len(chunk_indices),
            message_start_time=min_log_time or 0,
            message_end_time=max_log_time or 0,
            channel_message_counts=combined_channel_counts,
        )
        group_start = summary_builder.count
        stats.write(summary_builder)
        summary_offsets.append(
            SummaryOffset(
                group_opcode=int(Opcode.STATISTICS),
                group_start=summary_start + group_start,
                group_length=summary_builder.count - group_start,
            )
        )

        group_start = summary_builder.count
        for c_idx in chunk_indices:
            c_idx.write(summary_builder)
        summary_offsets.append(
            SummaryOffset(
                group_opcode=int(Opcode.CHUNK_INDEX),
                group_start=summary_start + group_start,
                group_length=summary_builder.count - group_start,
            )
        )

        group_start = summary_builder.count
        for m_idx in metadata_indexes:
            m_idx.write(summary_builder)
        summary_offsets.append(
            SummaryOffset(
                group_opcode=int(Opcode.METADATA_INDEX),
                group_start=summary_start + group_start,
                group_length=summary_builder.count - group_start,
            )
        )

        summary_offset_start = summary_start + summary_builder.count
        for so in summary_offsets:
            so.write(summary_builder)

        summary_data = summary_builder.end()
        summary_length = len(summary_data)
        summary_crc = zlib.crc32(summary_data)
        summary_crc = zlib.crc32(
            struct.pack(
                "<BQQQ",
                int(Opcode.FOOTER),
                8 + 8 + 4,
                0 if summary_length == 0 else summary_start,
                summary_offset_start,
            ),
            summary_crc,
        )

        out_f.write(summary_data)
        footer_rb = RecordBuilder()
        Footer(
            summary_start=0 if summary_length == 0 else summary_start,
            summary_offset_start=summary_offset_start,
            summary_crc=summary_crc,
        ).write(footer_rb)
        out_f.write(footer_rb.end())
        out_f.write(MCAP0_MAGIC)

    if on_write_progress is not None:
        on_write_progress(total_chunk_bytes, total_chunk_bytes)

    return total_messages, topic_counts


def _merge_single_process(
    input_paths: list[str | Path],
    out: Path,
    offsets: dict[str, int],
    compression: str,
    chunk_size: int,
    on_progress: Callable[[int, int], None] | None,
) -> dict[str, object]:
    """Single-process streaming k-way merge fallback (handles unindexed MCAPs and small files)."""
    comp_type = _validate_compression(compression)
    open_files = []
    iterators: list[Iterator[tuple[Any, Any, Any]]] = []
    src_paths: list[Path] = []
    src_offsets: list[int] = []
    # Heap items: (adjusted_log_time, source_idx, msg_counter, schema, channel, message)
    heap: list[tuple[int, int, int, Any, Any, Any]] = []
    total_expected = 0

    try:
        for src_idx, src_path_raw in enumerate(input_paths):
            src_path = Path(src_path_raw)
            f = src_path.open("rb")
            open_files.append(f)
            try:
                reader = make_reader(f)
                try:
                    summary = reader.get_summary()
                    if summary is not None and summary.statistics is not None:
                        total_expected += int(summary.statistics.message_count)
                except Exception:
                    pass
                it = reader.iter_messages()
                first = next(it, None)
            except Exception as exc:
                raise RuntimeError(
                    f"Corrupted or truncated MCAP file '{src_path}': "
                    f"{type(exc).__name__}: {exc}"
                ) from exc
            iterators.append(it)
            src_paths.append(src_path)
            offset = offsets.get(str(src_path), offsets.get(src_path.stem, 0))
            src_offsets.append(offset)
            if first is not None:
                schema, channel, message = first
                heapq.heappush(
                    heap,
                    (message.log_time + offset, src_idx, 0, schema, channel, message),
                )

        if on_progress is not None:
            on_progress(0, total_expected)

        schema_map: dict[tuple[str, str, bytes], int] = {}
        channel_map: dict[tuple[str, str, int], int] = {}
        topic_counts: dict[str, int] = {}
        total_messages = 0
        progress_stride = max(1, min(250, total_expected // 100)) if total_expected > 0 else 250

        with out.open("wb") as out_f:
            writer = Writer(
                out_f,
                chunk_size=chunk_size,
                compression=comp_type,
            )
            writer.start(profile="ros2", library=_MERGER_LIBRARY)

            counters = [0] * len(input_paths)
            while heap:
                adj_log_time, src_idx, _cnt, schema, channel, message = heapq.heappop(heap)
                offset = src_offsets[src_idx]

                schema_id = 0
                if schema is not None:
                    s_key = (schema.name, schema.encoding, schema.data)
                    schema_id = schema_map.get(s_key, 0)
                    if schema_id == 0:
                        schema_id = writer.register_schema(
                            name=schema.name,
                            encoding=schema.encoding,
                            data=schema.data,
                        )
                        schema_map[s_key] = schema_id

                c_key = (channel.topic, channel.message_encoding, schema_id)
                out_chan_id = channel_map.get(c_key)
                if out_chan_id is None:
                    out_chan_id = writer.register_channel(
                        schema_id=schema_id,
                        topic=channel.topic,
                        message_encoding=channel.message_encoding,
                        metadata=dict(channel.metadata),
                    )
                    channel_map[c_key] = out_chan_id

                writer.add_message(
                    channel_id=out_chan_id,
                    log_time=adj_log_time,
                    data=message.data,
                    publish_time=message.publish_time + offset,
                    sequence=message.sequence,
                )
                topic_counts[channel.topic] = topic_counts.get(channel.topic, 0) + 1
                total_messages += 1
                if on_progress is not None and (total_messages % progress_stride == 0):
                    on_progress(total_messages, max(total_expected, total_messages))

                try:
                    nxt = next(iterators[src_idx], None)
                except Exception as exc:
                    raise RuntimeError(
                        f"Corrupted or truncated MCAP file '{src_paths[src_idx]}': "
                        f"{type(exc).__name__}: {exc}"
                    ) from exc
                if nxt is not None:
                    counters[src_idx] += 1
                    n_schema, n_channel, n_message = nxt
                    heapq.heappush(
                        heap,
                        (
                            n_message.log_time + offset,
                            src_idx,
                            counters[src_idx],
                            n_schema,
                            n_channel,
                            n_message,
                        ),
                    )

            writer.add_metadata(
                name="cambridge_merge",
                data={
                    "sources": json.dumps([str(p) for p in input_paths]),
                    "topic_counts": json.dumps(topic_counts),
                    "total_messages": str(total_messages),
                },
            )
            writer.finish()

        if on_progress is not None:
            on_progress(total_messages, max(total_expected, total_messages))

        metadata_path = write_ros2_bag_metadata(out)
        return {
            "output_path": str(out),
            "metadata_path": str(metadata_path),
            "total_messages": total_messages,
            "topic_counts": topic_counts,
            "workers": 1,
        }
    finally:
        for f in open_files:
            f.close()


def _prescan_inputs(
    input_paths: list[str | Path],
    offsets: dict[str, int],
) -> tuple[
    bool,
    list[_SourceScan],
    dict[int, Schema],
    dict[int, Channel],
    int,
    int,
    int | None,
    int | None,
]:
    """Inspect summaries of all inputs to build unified schema/channel maps and time bounds.

    Returns `(can_parallelize, scans, global_schemas, global_channels,
    total_expected, total_uncompressed_bytes, global_start_ns, global_end_ns)`.
    """
    scans: list[_SourceScan] = []
    schema_key_to_id: dict[tuple[str, str, bytes], int] = {}
    channel_key_to_id: dict[tuple[str, str, int], int] = {}
    global_schemas: dict[int, Schema] = {}
    global_channels: dict[int, Channel] = {}
    total_expected = 0
    total_uncompressed_bytes = 0
    global_start_ns: int | None = None
    global_end_ns: int | None = None

    for src_idx, src_path_raw in enumerate(input_paths):
        src_path = Path(src_path_raw)
        offset = offsets.get(str(src_path), offsets.get(src_path.stem, 0))
        try:
            with src_path.open("rb") as f:
                reader = make_reader(f)
                summary = reader.get_summary()
        except Exception:
            return False, [], {}, {}, 0, 0, None, None

        if summary is None or summary.statistics is None:
            return False, [], {}, {}, 0, 0, None, None

        stats = summary.statistics
        msg_count = int(stats.message_count)
        if msg_count == 0:
            continue

        # Parallel time-range seeking requires chunk indexes.
        if not summary.chunk_indexes:
            return False, [], {}, {}, 0, 0, None, None

        src_chan_map: dict[int, int] = {}
        for ch_id, ch in sorted(summary.channels.items()):
            schema = summary.schemas.get(ch.schema_id) if ch.schema_id != 0 else None
            global_schema_id = 0
            if schema is not None:
                s_key = (schema.name, schema.encoding, schema.data)
                global_schema_id = schema_key_to_id.get(s_key, 0)
                if global_schema_id == 0:
                    global_schema_id = len(global_schemas) + 1
                    schema_key_to_id[s_key] = global_schema_id
                    global_schemas[global_schema_id] = Schema(
                        id=global_schema_id,
                        name=schema.name,
                        encoding=schema.encoding,
                        data=schema.data,
                    )

            c_key = (ch.topic, ch.message_encoding, global_schema_id)
            global_ch_id = channel_key_to_id.get(c_key)
            if global_ch_id is None:
                global_ch_id = len(global_channels) + 1
                channel_key_to_id[c_key] = global_ch_id
                global_channels[global_ch_id] = Channel(
                    id=global_ch_id,
                    schema_id=global_schema_id,
                    topic=ch.topic,
                    message_encoding=ch.message_encoding,
                    metadata=dict(ch.metadata),
                )
            src_chan_map[ch_id] = global_ch_id

        raw_start = int(stats.message_start_time)
        raw_end = int(stats.message_end_time)
        adj_start = raw_start + offset
        adj_end = raw_end + offset
        if global_start_ns is None or adj_start < global_start_ns:
            global_start_ns = adj_start
        if global_end_ns is None or adj_end > global_end_ns:
            global_end_ns = adj_end

        chunk_spans: list[tuple[int, int, int]] = []
        for ci in summary.chunk_indexes:
            weight = max(1, int(ci.uncompressed_size))
            total_uncompressed_bytes += weight
            chunk_spans.append(
                (int(ci.message_start_time) + offset, int(ci.message_end_time) + offset, weight)
            )

        total_expected += msg_count
        scans.append(
            _SourceScan(
                src_idx=src_idx,
                path=str(src_path),
                offset_ns=offset,
                raw_start_ns=raw_start,
                raw_end_ns=raw_end,
                message_count=msg_count,
                chan_id_map=src_chan_map,
                chunk_spans=chunk_spans,
            )
        )

    return (
        True,
        scans,
        global_schemas,
        global_channels,
        total_expected,
        total_uncompressed_bytes,
        global_start_ns,
        global_end_ns,
    )


def merge_mcap_files(
    input_paths: list[str | Path],
    output_path: str | Path,
    time_offsets_ns: dict[str, int] | None = None,
    compression: str = "none",
    on_progress: Callable[[int, int], None] | None = None,
    on_write_progress: Callable[[int, int], None] | None = None,
    workers: int | None = None,
    chunk_size: int = 1024 * 1024,
    temp_dir: str | Path | None = None,
    skip_corrupted: bool = False,
) -> dict[str, object]:
    """Merge multiple MCAP files into one time-sorted ROS 2 MCAP file.

    When `workers` > 1 (or auto-selected for large / compressed recordings), splits the
    indexed MCAP timeline into disjoint time slices, merges and compresses chunks in
    parallel worker processes, and stitches raw MCAP chunks together without re-encoding.

    Args:
        input_paths: List of source MCAP files (e.g., pc1_cams.mcap, pc2_cams.mcap, ros2.mcap).
        output_path: Destination merged MCAP file path.
        time_offsets_ns: Optional mapping from input file path (or stem) to nanosecond offset
            to add to every message's log_time and publish_time.
        compression: Output MCAP chunk compression ("none", "lz4", or "zstd").
        on_progress: Optional callback invoked with (messages_merged, total_expected_messages).
        on_write_progress: Optional callback invoked with (bytes_written, total_bytes) while
            stitching worker chunks into the final output MCAP file.
        workers: Number of parallel worker processes (default: auto up to 8 CPU cores;
            pass 1 to force single-process merge).
        chunk_size: Target uncompressed MCAP chunk size in bytes (default: 1 MiB).
        skip_corrupted: When True, pre-check inputs and skip empty or corrupted/truncated
            MCAP files instead of aborting the merge.
    """
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    offsets = time_offsets_ns or {}
    _validate_compression(compression)

    skipped_files: list[dict[str, object]] = []
    effective_inputs: list[str | Path] = list(input_paths)
    if skip_corrupted and effective_inputs:
        valid_inputs: list[str | Path] = []
        for raw in effective_inputs:
            health = inspect_mcap_health(raw)
            if health.status == "valid":
                valid_inputs.append(raw)
            else:
                skipped_files.append(health.to_dict())
        if not valid_inputs:
            raise RuntimeError(
                f"No valid MCAP files left to merge ({len(skipped_files)} file(s) skipped)."
            )
        effective_inputs = valid_inputs

    default_workers = min(8, max(1, os.cpu_count() or 1))
    num_workers = max(1, workers if workers is not None else default_workers)

    def _finish(result: dict[str, object]) -> dict[str, object]:
        result["skipped_files"] = skipped_files
        return result

    if num_workers == 1 or not effective_inputs:
        return _finish(
            _merge_single_process(
                input_paths=effective_inputs,
                out=out,
                offsets=offsets,
                compression=compression,
                chunk_size=chunk_size,
                on_progress=on_progress,
            )
        )

    (
        can_parallel,
        scans,
        global_schemas,
        global_channels,
        total_expected,
        total_uncompressed_bytes,
        global_start_ns,
        global_end_ns,
    ) = _prescan_inputs(effective_inputs, offsets)

    if (
        not can_parallel
        or not scans
        or total_expected == 0
        or global_start_ns is None
        or global_end_ns is None
    ):
        return _finish(
            _merge_single_process(
                input_paths=effective_inputs,
                out=out,
                offsets=offsets,
                compression=compression,
                chunk_size=chunk_size,
                on_progress=on_progress,
            )
        )

    # In auto mode (workers=None), only engage multiprocessing when CPU work outweighs
    # spawn startup and temp-chunk stitching overhead (explicit workers>=2 always runs parallel).
    if workers is None:
        compressing_out = compression in ("lz4", "zstd")
        enough_work = total_expected >= 150_000 or (
            compressing_out
            and (total_expected >= 100_000 or total_uncompressed_bytes >= 512 * 1024 * 1024)
        )
        if not enough_work:
            return _finish(
                _merge_single_process(
                    input_paths=effective_inputs,
                    out=out,
                    offsets=offsets,
                    compression=compression,
                    chunk_size=chunk_size,
                    on_progress=on_progress,
                )
            )

    splits = _compute_time_splits(scans, global_start_ns, global_end_ns, num_workers)
    if not splits:
        return _finish(
            _merge_single_process(
                input_paths=effective_inputs,
                out=out,
                offsets=offsets,
                compression=compression,
                chunk_size=chunk_size,
                on_progress=on_progress,
            )
        )

    bounds: list[int | None] = [None, *splits, None]
    progress_stride = max(64, min(1000, total_expected // 200)) if total_expected > 0 else 250

    if on_progress is not None:
        on_progress(0, total_expected)

    tmp_parent: str | None = None
    if temp_dir is not None:
        tmp_parent_path = Path(temp_dir)
        tmp_parent_path.mkdir(parents=True, exist_ok=True)
        tmp_parent = str(tmp_parent_path)
    tmp_dir = Path(tempfile.mkdtemp(prefix="cambridge_merge_", dir=tmp_parent))
    try:
        jobs: list[_MergeSliceJob] = []
        for s_idx in range(len(bounds) - 1):
            adj_start = bounds[s_idx]
            adj_end = bounds[s_idx + 1]
            overlapping_sources: list[tuple[str, int, dict[int, int]]] = []
            for scan in scans:
                raw_start = (adj_start - scan.offset_ns) if adj_start is not None else None
                raw_end = (adj_end - scan.offset_ns) if adj_end is not None else None
                if raw_start is not None and scan.raw_end_ns < raw_start:
                    continue
                if raw_end is not None and scan.raw_start_ns >= raw_end:
                    continue
                overlapping_sources.append((scan.path, scan.offset_ns, scan.chan_id_map))
            if not overlapping_sources:
                continue
            jobs.append(
                _MergeSliceJob(
                    slice_index=s_idx,
                    out_chunks_path=str(tmp_dir / f"slice_{s_idx:04d}.chunks"),
                    sources=overlapping_sources,
                    adj_start_ns=adj_start,
                    adj_end_ns=adj_end,
                    compression=compression,
                    chunk_size=chunk_size,
                    progress_stride=progress_stride,
                )
            )

        if len(jobs) <= 1:
            return _finish(
                _merge_single_process(
                    input_paths=effective_inputs,
                    out=out,
                    offsets=offsets,
                    compression=compression,
                    chunk_size=chunk_size,
                    on_progress=on_progress,
                )
            )

        actual_workers = min(num_workers, len(jobs))
        mp_ctx = multiprocessing.get_context("spawn")
        slice_results: list[_MergeSliceResult] = []

        if on_progress is not None:
            with mp_ctx.Manager() as manager:
                prog_q = manager.Queue()
                stop_prog = threading.Event()
                completed = 0

                def _drain_progress() -> None:
                    nonlocal completed
                    while not stop_prog.is_set():
                        try:
                            inc = prog_q.get(timeout=0.1)
                            if inc is None:
                                break
                            completed += int(inc)
                            on_progress(
                                min(completed, total_expected),
                                max(total_expected, completed),
                            )
                        except Exception:
                            continue

                prog_thread = threading.Thread(target=_drain_progress, daemon=True)
                prog_thread.start()
                try:
                    with ProcessPoolExecutor(
                        max_workers=actual_workers, mp_context=mp_ctx
                    ) as pool:
                        futs = [pool.submit(_merge_slice_worker, job, prog_q) for job in jobs]
                        for fut in as_completed(futs):
                            slice_results.append(fut.result())
                finally:
                    stop_prog.set()
                    prog_q.put(None)
                    prog_thread.join(timeout=2.0)
        else:
            with ProcessPoolExecutor(max_workers=actual_workers, mp_context=mp_ctx) as pool:
                futs = [pool.submit(_merge_slice_worker, job, None) for job in jobs]
                for fut in as_completed(futs):
                    slice_results.append(fut.result())

        if on_progress is not None:
            on_progress(total_expected, total_expected)

        total_messages, topic_counts = _stitch_merged_mcap(
            output_path=out,
            input_paths=effective_inputs,
            schemas=global_schemas,
            channels=global_channels,
            slice_results=slice_results,
            on_write_progress=on_write_progress,
        )
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)

    if on_progress is not None:
        on_progress(total_messages, max(total_expected, total_messages))

    metadata_path = write_ros2_bag_metadata(out)
    return _finish(
        {
            "output_path": str(out),
            "metadata_path": str(metadata_path),
            "total_messages": total_messages,
            "topic_counts": topic_counts,
            "workers": actual_workers,
        }
    )

"""Timestamp-aligned MCAP merger for combining multi-host and ROS 2 recordings."""

from __future__ import annotations

import heapq
import json
from collections.abc import Callable, Iterator
from pathlib import Path

from mcap.reader import make_reader
from mcap.writer import CompressionType, Writer

from cambridge.recorder.ros2_metadata import write_ros2_bag_metadata

_COMPRESSION_MAP = {
    "none": CompressionType.NONE,
    "lz4": CompressionType.LZ4,
    "zstd": CompressionType.ZSTD,
}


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
        candidates = sorted(p.rglob("*.mcap"), key=lambda x: str(x)) if p.is_dir() else [p]
        for c in candidates:
            resolved = c.resolve()
            if exclude_resolved is not None and resolved == exclude_resolved:
                continue
            if resolved not in seen:
                seen.add(resolved)
                found.append(c)

    return sorted(found, key=lambda x: x.name)


def merge_mcap_files(
    input_paths: list[str | Path],
    output_path: str | Path,
    time_offsets_ns: dict[str, int] | None = None,
    compression: str = "none",
    on_progress: Callable[[int, int], None] | None = None,
) -> dict[str, object]:
    """Merge multiple MCAP files into one time-sorted ROS 2 MCAP file.

    Args:
        input_paths: List of source MCAP files (e.g., pc1_cams.mcap, pc2_cams.mcap, ros2.mcap).
        output_path: Destination merged MCAP file path.
        time_offsets_ns: Optional mapping from input file path (or stem) to nanosecond offset
            to add to every message's log_time and publish_time.
        compression: Output MCAP chunk compression ("none", "lz4", or "zstd").
        on_progress: Optional callback invoked with (messages_merged, total_expected_messages).
    """
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    offsets = time_offsets_ns or {}

    open_files = []
    iterators: list[Iterator[tuple[object, object, object]]] = []
    # Heap items: (adjusted_log_time, source_idx, msg_counter, schema, channel, message)
    heap: list[tuple[int, int, int, object, object, object]] = []
    total_expected = 0

    try:
        for src_idx, src_path_raw in enumerate(input_paths):
            src_path = Path(src_path_raw)
            f = src_path.open("rb")
            open_files.append(f)
            reader = make_reader(f)
            try:
                summary = reader.get_summary()
                if summary is not None and summary.statistics is not None:
                    total_expected += int(summary.statistics.message_count)
            except Exception:
                pass
            it = reader.iter_messages()
            iterators.append(it)
            offset = offsets.get(str(src_path), offsets.get(src_path.stem, 0))
            first = next(it, None)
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
                compression=_COMPRESSION_MAP.get(compression, CompressionType.NONE),
            )
            writer.start(profile="ros2", library="cambridge-merger-0.1.0")

            counters = [0] * len(input_paths)
            while heap:
                adj_log_time, src_idx, _cnt, schema, channel, message = heapq.heappop(heap)
                src_path = Path(input_paths[src_idx])
                offset = offsets.get(str(src_path), offsets.get(src_path.stem, 0))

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

                nxt = next(iterators[src_idx], None)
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
        }
    finally:
        for f in open_files:
            f.close()

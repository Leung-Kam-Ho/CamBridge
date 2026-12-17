"""Tests for ROS 2 CDR encoding, MCAP writing, standalone MP4+JSONL, and MCAP merging."""

from __future__ import annotations

import json
import time
from pathlib import Path

import av
import pytest
from mcap.reader import NonSeekingReader, SeekingReader, make_reader
from mcap.writer import CompressionType, Writer

from cambridge.config import RecordingConfig, default_mock_config
from cambridge.controller import LocalAgent
from cambridge.protocol import CapturedFrame
from cambridge.recorder import (
    ROS2_COMPRESSED_IMAGE_SCHEMA_NAME,
    McapCameraWriter,
    clean_mcap_files,
    decode_compressed_image_cdr,
    encode_compressed_image_cdr,
    expand_mcap_inputs,
    inspect_mcap_health,
    merge_mcap_files,
    recover_mcap_file,
)


@pytest.mark.parametrize(
    ("frame_id", "fmt"),
    [
        ("a", "jpeg"),
        ("ab", "h264"),
        ("abc", "jpeg"),
        ("abcd", "jpeg"),
        ("cam_left_optical_frame", "jpeg"),
        ("cam_0_optical_frame", "h264"),
    ],
)
def test_cdr_compressed_image_alignment_roundtrip(frame_id: str, fmt: str) -> None:
    wall_ns = 1_735_000_123_456_789_012
    payload = b"\xff\xd8\xff\xe0" + bytes(range(64)) + b"\xff\xd9"
    cdr = encode_compressed_image_cdr(stamp_ns=wall_ns, frame_id=frame_id, fmt=fmt, data=payload)
    decoded = decode_compressed_image_cdr(cdr)

    assert decoded.sec == wall_ns // 1_000_000_000
    assert decoded.nanosec == wall_ns % 1_000_000_000
    assert decoded.stamp_ns == wall_ns
    assert decoded.frame_id == frame_id
    assert decoded.format == fmt
    assert decoded.data == payload


def test_multicam_session_records_mcap_and_mp4(tmp_path: Path) -> None:
    cfg = default_mock_config(num_cameras=3)
    cfg.recording = RecordingConfig(
        mode="standalone",
        output_dir=str(tmp_path),
        write_mcap=True,
        write_mp4=True,
        mcap_compression="none",
    )
    cfg.machines[0].storage_dir = str(tmp_path)

    agent = LocalAgent(cfg)
    agent.start()
    try:
        time.sleep(0.2)
        agent.start_recording(session_id="test_sync_session")
        time.sleep(0.6)
        summary = agent.stop_recording()
    finally:
        agent.stop()

    assert summary is not None
    assert summary.frames_written >= 20
    assert summary.frames_dropped == 0
    assert summary.mcap_path is not None

    mcap_path = Path(summary.mcap_path)
    assert mcap_path.exists()

    with mcap_path.open("rb") as f:
        reader = make_reader(f)
        header = reader.get_header()
        assert header.profile == "ros2"

        topics_seen: set[str] = set()
        msg_count = 0
        for schema, channel, message in reader.iter_messages():
            assert schema is not None
            assert schema.name == ROS2_COMPRESSED_IMAGE_SCHEMA_NAME
            assert schema.encoding == "ros2msg"
            assert channel.message_encoding == "cdr"
            decoded = decode_compressed_image_cdr(message.data)
            assert decoded.stamp_ns == message.log_time
            assert decoded.format == "jpeg"
            assert decoded.data[:2] == b"\xff\xd8" and decoded.data[-2:] == b"\xff\xd9"
            topics_seen.add(channel.topic)
            msg_count += 1

    assert topics_seen == {
        "/cam/cam_0/compressed",
        "/cam/cam_1/compressed",
        "/cam/cam_2/compressed",
    }
    assert msg_count == summary.frames_written

    # Verify standalone MP4 + timestamps.jsonl
    assert summary.timestamps_path is not None
    ts_file = Path(summary.timestamps_path)
    assert ts_file.exists()
    lines = [json.loads(line) for line in ts_file.read_text(encoding="utf-8").splitlines() if line]
    assert len(lines) == msg_count

    for cam_id in ("cam_0", "cam_1", "cam_2"):
        mp4_path = tmp_path / "test_sync_session" / f"{cam_id}.mp4"
        assert mp4_path.exists()
        with av.open(str(mp4_path), mode="r") as container:
            packets = list(container.demux(video=0))
            assert len(packets) >= 5


def test_merge_mcap_files_with_clock_offset(tmp_path: Path) -> None:
    mcap1 = tmp_path / "pc1.mcap"
    mcap2 = tmp_path / "pc2.mcap"
    merged = tmp_path / "merged.mcap"

    base_ns = 1_735_000_000_000_000_000

    w1 = McapCameraWriter(mcap1, metadata={"session_id": "s1", "machine_id": "pc1"})
    for i in range(5):
        w1.write_frame(
            CapturedFrame(
                camera_id="cam_1",
                machine_id="pc1",
                seq=i,
                wall_ns=base_ns + i * 33_000_000,
                mono_ns=i * 33_000_000,
                hw_pts_ns=None,
                width=640,
                height=480,
                codec="jpeg",
                data=b"\xff\xd8pc1\xff\xd9",
                frame_id="cam_1_optical_frame",
                topic="/cam/cam_1/compressed",
            )
        )
    w1.close()

    w2 = McapCameraWriter(mcap2, metadata={"session_id": "s1", "machine_id": "pc2"})
    for i in range(5):
        # Simulated +10ms clock skew on pc2
        w2.write_frame(
            CapturedFrame(
                camera_id="cam_2",
                machine_id="pc2",
                seq=i,
                wall_ns=base_ns + i * 33_000_000 + 25_000_000,
                mono_ns=i * 33_000_000,
                hw_pts_ns=None,
                width=640,
                height=480,
                codec="jpeg",
                data=b"\xff\xd8pc2\xff\xd9",
                frame_id="cam_2_optical_frame",
                topic="/cam/cam_2/compressed",
            )
        )
    w2.close()

    # Apply -10ms offset correction to pc2
    res = merge_mcap_files(
        [mcap1, mcap2],
        merged,
        time_offsets_ns={"pc2": -10_000_000},
    )
    assert res["total_messages"] == 10
    assert res["topic_counts"] == {"/cam/cam_1/compressed": 5, "/cam/cam_2/compressed": 5}

    with merged.open("rb") as f:
        reader = make_reader(f)
        times = [msg.log_time for _s, _c, msg in reader.iter_messages()]
    assert times == sorted(times)
    assert len(times) == 10


def test_rolling_autosave_segments_readable_mid_recording(tmp_path: Path) -> None:
    cfg = default_mock_config(num_cameras=2)
    cfg.recording = RecordingConfig(
        mode="standalone",
        output_dir=str(tmp_path),
        write_mcap=True,
        write_mp4=False,
        segment_duration_s=0.25,
    )
    cfg.machines[0].storage_dir = str(tmp_path)

    agent = LocalAgent(cfg)
    agent.start()
    try:
        time.sleep(0.15)
        agent.start_recording(session_id="autosave_test")

        # Wait for at least 1 segment to auto-save while recording is still active
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            snap = agent.get_snapshot()
            if int(snap["recording"]["segments_saved"]) >= 1:
                break
            time.sleep(0.05)

        assert int(agent.get_snapshot()["recording"]["segments_saved"]) >= 1

        # Verify seg0000 is ALREADY finalized and readable mid-recording (crash-safe!)
        seg0 = tmp_path / "autosave_test" / "autosave_test_local_seg0000.mcap"
        assert seg0.exists()
        with seg0.open("rb") as f:
            r0 = make_reader(f)
            assert r0.get_summary() is not None
            assert r0.get_summary().statistics.message_count > 0

        time.sleep(0.35)
        summary = agent.stop_recording()
    finally:
        agent.stop()

    assert summary is not None
    assert len(summary.mcap_paths) >= 2
    assert summary.segments_saved == len(summary.mcap_paths)

    total_in_segments = 0
    for p_str in summary.mcap_paths:
        with Path(p_str).open("rb") as f:
            r = make_reader(f)
            total_in_segments += int(r.get_summary().statistics.message_count)
    assert total_in_segments == summary.frames_written

    # Verify folder-based expansion sorts segments by name and excludes output file
    combined = tmp_path / "autosave_test" / "combined.mcap"
    discovered = expand_mcap_inputs([tmp_path / "autosave_test"], exclude=combined)
    assert [p.name for p in discovered] == sorted(p.name for p in discovered)
    assert len(discovered) == len(summary.mcap_paths)
    merged_res = merge_mcap_files(discovered, combined)
    assert merged_res["total_messages"] == summary.frames_written


def _read_all_messages_strict(
    mcap_path: Path,
) -> list[tuple[str, str | None, int, int, int, bytes]]:
    """Read every message via both SeekingReader and NonSeekingReader with CRC validation."""
    with mcap_path.open("rb") as f:
        s_reader = SeekingReader(f, validate_crcs=True)
        seeking_msgs = [
            (
                ch.topic,
                schema.name if schema is not None else None,
                msg.log_time,
                msg.publish_time,
                msg.sequence,
                msg.data,
            )
            for schema, ch, msg in s_reader.iter_messages()
        ]
    with mcap_path.open("rb") as f:
        ns_reader = NonSeekingReader(f, validate_crcs=True)
        non_seeking_msgs = [
            (
                ch.topic,
                schema.name if schema is not None else None,
                msg.log_time,
                msg.publish_time,
                msg.sequence,
                msg.data,
            )
            for schema, ch, msg in ns_reader.iter_messages()
        ]
    assert seeking_msgs == non_seeking_msgs
    return seeking_msgs


@pytest.mark.parametrize("compression", ["none", "lz4", "zstd"])
def test_parallel_merge_matches_single_process_exactly(
    tmp_path: Path, compression: str
) -> None:
    """Parallel time-sliced merge matches single-process in message content & indexes."""
    base_ns = 1_735_100_000_000_000_000
    mcap1 = tmp_path / "host_a.mcap"
    mcap2 = tmp_path / "host_b.mcap"
    mcap3 = tmp_path / "ros2_extra.mcap"

    # Write 3 overlapping MCAP files with multiple chunks, schemas, and a schemaless topic.
    w1 = McapCameraWriter(mcap1, compression="none")
    for i in range(60):
        # Include a 5-second gap midway to test unbalanced timeline splitting
        gap = 5_000_000_000 if i >= 30 else 0
        w1.write_frame(
            CapturedFrame(
                camera_id="cam_a",
                machine_id="host_a",
                seq=i,
                wall_ns=base_ns + gap + i * 20_000_000,
                mono_ns=i * 20_000_000,
                hw_pts_ns=None,
                width=640,
                height=480,
                codec="jpeg",
                data=b"\xff\xd8" + (f"a{i:04d}".encode() * 400) + b"\xff\xd9",
                frame_id="cam_a_frame",
                topic="/cam/a/compressed",
            )
        )
    w1.close()

    w2 = McapCameraWriter(mcap2, compression="zstd")
    for i in range(60):
        gap = 5_000_000_000 if i >= 30 else 0
        # Offset by +15ms so we can test negative time_offsets_ns correction
        w2.write_frame(
            CapturedFrame(
                camera_id="cam_b",
                machine_id="host_b",
                seq=i,
                wall_ns=base_ns + gap + i * 20_000_000 + 25_000_000,
                mono_ns=i * 20_000_000,
                hw_pts_ns=None,
                width=640,
                height=480,
                codec="jpeg",
                data=b"\xff\xd8" + (f"b{i:04d}".encode() * 400) + b"\xff\xd9",
                frame_id="cam_b_frame",
                topic="/cam/b/compressed",
            )
        )
    w2.close()

    with mcap3.open("wb") as f:
        w3 = Writer(f, chunk_size=4096, compression=CompressionType.LZ4)
        w3.start(profile="ros2", library="test")
        s_str = w3.register_schema("std_msgs/msg/String", "ros2msg", b"string data\n")
        ch_str = w3.register_channel("/status", "cdr", s_str, {"source": "ros2"})
        ch_raw = w3.register_channel("/raw_no_schema", "raw", 0, {})
        for i in range(60):
            gap = 5_000_000_000 if i >= 30 else 0
            ts = base_ns + gap + i * 20_000_000 + 10_000_000
            w3.add_message(
                ch_str, log_time=ts, data=f"msg-{i}".encode(), publish_time=ts, sequence=i
            )
            w3.add_message(
                ch_raw, log_time=ts, data=f"raw-{i}".encode(), publish_time=ts, sequence=i
            )
        w3.finish()

    offsets = {"host_b": -15_000_000}
    out_seq = tmp_path / f"merged_seq_{compression}.mcap"
    out_par = tmp_path / f"merged_par_{compression}.mcap"

    res_seq = merge_mcap_files(
        [mcap1, mcap2, mcap3],
        out_seq,
        time_offsets_ns=offsets,
        compression=compression,
        workers=1,
        chunk_size=16 * 1024,
    )

    progress_updates: list[tuple[int, int]] = []
    write_updates: list[tuple[int, int]] = []
    custom_tmp = tmp_path / f"merge_tmp_{compression}"
    res_par = merge_mcap_files(
        [mcap1, mcap2, mcap3],
        out_par,
        time_offsets_ns=offsets,
        compression=compression,
        workers=4,
        chunk_size=16 * 1024,
        temp_dir=custom_tmp,
        on_progress=lambda done, total: progress_updates.append((done, total)),
        on_write_progress=lambda written, total: write_updates.append((written, total)),
    )
    assert custom_tmp.exists()
    assert list(custom_tmp.iterdir()) == []  # temp subdir cleaned up after merge

    assert res_seq["workers"] == 1
    assert res_par["workers"] >= 2
    assert res_par["total_messages"] == res_seq["total_messages"] == 240
    assert res_par["topic_counts"] == res_seq["topic_counts"]

    # Verify merge and write progress updates were monotonic and reached completion
    assert progress_updates[0] == (0, 240)
    assert progress_updates[-1] == (240, 240)
    dones = [d for d, _t in progress_updates]
    assert dones == sorted(dones)

    assert len(write_updates) >= 2
    assert write_updates[0][0] == 0
    assert write_updates[-1][0] == write_updates[-1][1] > 0
    written_seq = [w for w, _t in write_updates]
    assert written_seq == sorted(written_seq)

    # Verify identical ordered messages across SeekingReader + NonSeekingReader with CRC checks
    msgs_seq = _read_all_messages_strict(out_seq)
    msgs_par = _read_all_messages_strict(out_par)
    assert msgs_par == msgs_seq
    times = [m[2] for m in msgs_par]
    assert times == sorted(times)

    # Verify ChunkIndex, MessageIndex, Statistics, MetadataIndex, and topic/time seeking
    with out_par.open("rb") as f:
        r = SeekingReader(f, validate_crcs=True)
        summary = r.get_summary()
        assert summary is not None and summary.statistics is not None
        stats = summary.statistics
        assert stats.message_count == 240
        assert stats.channel_count == 4
        assert stats.schema_count == 2  # CompressedImage + std_msgs/msg/String
        assert stats.chunk_count >= 4
        assert stats.metadata_count == 1
        assert stats.message_start_time == times[0]
        assert stats.message_end_time == times[-1]
        assert sum(stats.channel_message_counts.values()) == 240

        meta_records = list(r.iter_metadata())
        assert len(meta_records) == 1
        assert meta_records[0].name == "cambridge_merge"
        assert meta_records[0].metadata["total_messages"] == "240"

        # Time-range + topic filtered seek across stitched chunk boundaries
        mid_start = base_ns + 200_000_000
        mid_end = base_ns + 5_200_000_000
        filtered_par = [
            (c.topic, m.log_time, m.data)
            for _s, c, m in r.iter_messages(
                topics=["/cam/b/compressed", "/raw_no_schema"],
                starting_at=mid_start,
                ending_before=mid_end,
            )
        ]

    with out_seq.open("rb") as f:
        r_seq = SeekingReader(f, validate_crcs=True)
        filtered_seq = [
            (c.topic, m.log_time, m.data)
            for _s, c, m in r_seq.iter_messages(
                topics=["/cam/b/compressed", "/raw_no_schema"],
                starting_at=mid_start,
                ending_before=mid_end,
            )
        ]
    assert filtered_par == filtered_seq
    assert len(filtered_par) > 0


def test_parallel_merge_falls_back_cleanly_for_unchunked_and_empty_inputs(
    tmp_path: Path,
) -> None:
    """Unchunked input MCAPs fall back cleanly to single-process merge without error."""
    base_ns = 1_735_200_000_000_000_000
    unchunked = tmp_path / "unchunked.mcap"
    empty_mcap = tmp_path / "empty.mcap"
    out = tmp_path / "merged_fallback.mcap"

    with unchunked.open("wb") as f:
        w = Writer(f, use_chunking=False)
        w.start(profile="ros2", library="test")
        sid = w.register_schema("std_msgs/msg/String", "ros2msg", b"string data\n")
        cid = w.register_channel("/chat", "cdr", sid)
        for i in range(20):
            ts = base_ns + i * 1_000_000
            w.add_message(cid, log_time=ts, data=f"hi-{i}".encode(), publish_time=ts, sequence=i)
        w.finish()

    with empty_mcap.open("wb") as f:
        w = Writer(f)
        w.start(profile="ros2", library="test")
        w.finish()

    res = merge_mcap_files([unchunked, empty_mcap], out, workers=4)
    assert res["workers"] == 1
    assert res["total_messages"] == 20
    msgs = _read_all_messages_strict(out)
    assert len(msgs) == 20


def test_expand_mcap_inputs_skips_macos_metadata_files(tmp_path: Path) -> None:
    """macOS AppleDouble ._*.mcap and hidden directories like .Trashes are ignored."""
    real_mcap = tmp_path / "seg0000.mcap"
    apple_double = tmp_path / "._seg0000.mcap"
    trashed = tmp_path / ".Trashes" / "old.mcap"
    trashed.parent.mkdir(parents=True)

    real_mcap.write_bytes(b"real")
    apple_double.write_bytes(b"junk")
    trashed.write_bytes(b"trash")

    # Directory expansion skips both ._*.mcap and hidden subfolders
    assert expand_mcap_inputs([tmp_path]) == [real_mcap]
    # Direct file list (e.g. shell glob) also skips ._*.mcap
    assert expand_mcap_inputs([real_mcap, apple_double]) == [real_mcap]


def test_merge_reports_exact_corrupted_mcap_filename(tmp_path: Path) -> None:
    """Truncated/corrupted MCAP raises RuntimeError naming the exact offending file."""
    good = tmp_path / "good_seg0000.mcap"
    bad = tmp_path / "bad_truncated_seg0008.mcap"
    out = tmp_path / "merged.mcap"

    w = McapCameraWriter(good)
    w.write_frame(
        CapturedFrame(
            camera_id="cam_0",
            machine_id="host",
            seq=0,
            wall_ns=1_735_000_000_000_000_000,
            mono_ns=0,
            hw_pts_ns=None,
            width=640,
            height=480,
            codec="jpeg",
            data=b"\xff\xd8ok\xff\xd9",
            frame_id="cam_0_frame",
            topic="/cam/cam_0/compressed",
        )
    )
    w.close()

    # Truncate a valid MCAP mid-file so it has valid magic but no footer
    good_bytes = good.read_bytes()
    bad.write_bytes(good_bytes[: max(16, len(good_bytes) // 2)])

    with pytest.raises(RuntimeError, match=r"bad_truncated_seg0008\.mcap"):
        merge_mcap_files([good, bad], out)


def test_clean_recover_and_skip_corrupted_mcap(tmp_path: Path) -> None:
    """Truncated multi-chunk MCAP is recoverable, empty/header-only files are cleaned or skipped."""
    good = tmp_path / "seg0000.mcap"
    truncated_salvageable = tmp_path / "seg0001.mcap"
    header_only = tmp_path / "seg0002.mcap"
    zero_bytes = tmp_path / "seg0003.mcap"

    base_ns = 1_735_300_000_000_000_000

    # Write a valid 10-message MCAP
    with good.open("wb") as f:
        w = Writer(f, chunk_size=1024, compression=CompressionType.NONE)
        w.start(profile="ros2", library="test")
        sid = w.register_schema("std_msgs/msg/String", "ros2msg", b"string data\n")
        cid = w.register_channel("/cam/0", "cdr", sid, metadata={"camera_id": "cam_0"})
        for i in range(10):
            ts = base_ns + i * 10_000_000
            w.add_message(cid, log_time=ts, data=(b"x" * 200), publish_time=ts, sequence=i)
        w.finish()

    # Build a multi-chunk MCAP and truncate its last 20% (removes footer + tail chunk)
    full_multi = tmp_path / "_full_multi.mcap"
    with full_multi.open("wb") as f:
        w = Writer(f, chunk_size=512, compression=CompressionType.NONE)
        w.start(profile="ros2", library="test")
        sid = w.register_schema("std_msgs/msg/String", "ros2msg", b"string data\n")
        cid = w.register_channel("/cam/0", "cdr", sid, metadata={"camera_id": "cam_0"})
        for i in range(10, 40):
            ts = base_ns + i * 10_000_000
            w.add_message(cid, log_time=ts, data=(b"y" * 200), publish_time=ts, sequence=i)
        w.finish()
    raw_multi = full_multi.read_bytes()
    full_multi.unlink()
    truncated_salvageable.write_bytes(raw_multi[: int(len(raw_multi) * 0.75)])

    # Header-only truncated file (no complete messages) + 0-byte file
    header_only.write_bytes(raw_multi[:64])
    zero_bytes.write_bytes(b"")

    assert inspect_mcap_health(good).status == "valid"
    assert inspect_mcap_health(truncated_salvageable).status == "corrupted"
    assert inspect_mcap_health(header_only).status == "corrupted"
    assert inspect_mcap_health(zero_bytes).status == "empty"

    # 1) merge with skip_corrupted=True skips all 3 broken files and succeeds on good
    merged_skip = tmp_path / "merged_skip.mcap"
    res = merge_mcap_files(
        [good, truncated_salvageable, header_only, zero_bytes],
        merged_skip,
        skip_corrupted=True,
    )
    assert res["total_messages"] == 10
    assert len(res["skipped_files"]) == 3
    merged_skip.unlink()

    # 2) dry_run clean previews recovery + deletions without modifying files
    dry_report = clean_mcap_files([tmp_path], recover=True, delete_unrecoverable=True, dry_run=True)
    assert dry_report["valid_count"] == 1
    assert len(dry_report["repaired"]) == 1
    assert dry_report["repaired"][0]["messages"] > 0
    assert len(dry_report["deleted"]) == 2
    assert header_only.exists() and zero_bytes.exists()
    assert inspect_mcap_health(truncated_salvageable).status == "corrupted"

    # 3) real clean repairs truncated_salvageable in-place and deletes header_only + zero_bytes
    real_report = clean_mcap_files(
        [tmp_path], recover=True, delete_unrecoverable=True, dry_run=False
    )
    assert real_report["valid_count"] == 1
    assert len(real_report["repaired"]) == 1
    recovered_count = real_report["repaired"][0]["messages"]
    assert recovered_count > 0
    assert len(real_report["deleted"]) == 2
    assert not header_only.exists()
    assert not zero_bytes.exists()
    assert inspect_mcap_health(truncated_salvageable).status == "valid"

    # 4) recover_mcap_file on an empty file returns 0 and leaves no temp leftovers
    empty2 = tmp_path / "empty2.mcap"
    empty2.write_bytes(b"")
    assert recover_mcap_file(empty2) == 0
    empty2.unlink()

    # 5) merging the cleaned folder now succeeds cleanly with all valid + recovered messages
    merged_clean = tmp_path / "merged_clean.mcap"
    clean_inputs = expand_mcap_inputs([tmp_path], exclude=merged_clean)
    res2 = merge_mcap_files(clean_inputs, merged_clean)
    assert res2["total_messages"] == 10 + recovered_count
    assert len(_read_all_messages_strict(merged_clean)) == 10 + recovered_count

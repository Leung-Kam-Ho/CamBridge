"""Tests for ROS 2 CDR encoding, MCAP writing, standalone MP4+JSONL, and MCAP merging."""

from __future__ import annotations

import json
import time
from pathlib import Path

import av
import pytest
from mcap.reader import make_reader

from cambridge.config import RecordingConfig, default_mock_config
from cambridge.controller import LocalAgent
from cambridge.protocol import CapturedFrame
from cambridge.recorder import (
    ROS2_COMPRESSED_IMAGE_SCHEMA_NAME,
    McapCameraWriter,
    decode_compressed_image_cdr,
    encode_compressed_image_cdr,
    expand_mcap_inputs,
    merge_mcap_files,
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

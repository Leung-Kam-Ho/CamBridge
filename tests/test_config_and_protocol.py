"""Tests for YAML config validation and binary frame packet codec."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from cambridge.config import (
    CamBridgeConfig,
    CameraConfig,
    MachineConfig,
    default_mock_config,
    load_config,
    save_config,
)
from cambridge.protocol import CapturedFrame, decode_frame_packet, encode_frame_packet


def test_config_roundtrip(tmp_path: Path) -> None:
    cfg = default_mock_config(num_cameras=3)
    out = tmp_path / "cambridge.yaml"
    save_config(cfg, out)
    loaded = load_config(out)

    assert len(loaded.machines) == 1
    assert len(loaded.enabled_cameras()) == 3
    assert loaded.enabled_cameras()[0].topic == "/cam/cam_0/compressed"
    assert loaded.enabled_cameras()[0].frame_id == "cam_0_optical_frame"


def test_duplicate_camera_id_rejected() -> None:
    with pytest.raises(ValidationError, match="Duplicate camera id"):
        CamBridgeConfig(
            machines=[
                MachineConfig(
                    id="pc1",
                    cameras=[CameraConfig(id="cam_a"), CameraConfig(id="cam_a")],
                )
            ]
        )


def test_frame_packet_roundtrip() -> None:
    frame = CapturedFrame(
        camera_id="cam_wrist",
        machine_id="pc2",
        seq=42,
        wall_ns=1_730_000_000_123_456_789,
        mono_ns=987_654_321,
        hw_pts_ns=None,
        width=1280,
        height=720,
        codec="jpeg",
        data=b"\xff\xd8\xff\xe0MOCKJPEG\xff\xd9",
        frame_id="cam_wrist_optical_frame",
        topic="/cam/cam_wrist/compressed",
    )
    pkt = encode_frame_packet(frame)
    decoded = decode_frame_packet(pkt)
    assert decoded == frame

    frame_with_hw = CapturedFrame(
        camera_id="cam_top",
        machine_id="pc1",
        seq=7,
        wall_ns=1_730_000_001_000_000_000,
        mono_ns=1_000_000_000,
        hw_pts_ns=555_123_456,
        width=1920,
        height=1080,
        codec="h264",
        data=b"\x00\x00\x00\x01\x67FAKEH264",
        frame_id="cam_top_optical_frame",
        topic="/cam/cam_top/compressed",
    )
    assert decode_frame_packet(encode_frame_packet(frame_with_hw)) == frame_with_hw

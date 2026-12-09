"""Tests for Phase 4 extras: CameraInfo calibration, watchdog auto-reconnect, H.264, and TUI."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest
from mcap.reader import make_reader
from PIL import Image

from cambridge.calibration import (
    ROS2_CAMERA_INFO_SCHEMA_NAME,
    CameraCalibration,
    decode_camera_info_cdr,
    encode_camera_info_cdr,
    load_calibration_yaml,
)
from cambridge.capture.base import CameraBackend, FrameCallback
from cambridge.capture.h264_encoder import HardwareH264Encoder
from cambridge.config import (
    CamBridgeConfig,
    CameraConfig,
    MachineConfig,
    RecordingConfig,
    WatchdogConfig,
    default_mock_config,
)
from cambridge.controller import LocalAgent
from cambridge.protocol import CapturedFrame
from cambridge.ui import CamBridgeTUI


@pytest.mark.parametrize("frame_id", ["a", "ab", "abc", "abcd", "cam_left_optical_frame"])
@pytest.mark.parametrize("d_vals", [[], [-0.08, 0.02, 0.0, 0.0, 0.0]])
def test_calibration_yaml_and_camera_info_cdr_roundtrip(
    frame_id: str, d_vals: list[float]
) -> None:
    calib = load_calibration_yaml("configs/sample_calibration.yaml")
    calib = CameraCalibration(
        width=calib.width,
        height=calib.height,
        distortion_model=calib.distortion_model,
        d=d_vals,
        k=calib.k,
        r=calib.r,
        p=calib.p,
    )
    stamp_ns = 1_735_000_000_987_654_321
    raw = encode_camera_info_cdr(stamp_ns=stamp_ns, frame_id=frame_id, calib=calib)
    dec_stamp, dec_fid, dec_calib = decode_camera_info_cdr(raw)

    assert dec_stamp == stamp_ns
    assert dec_fid == frame_id
    assert dec_calib.width == 1280
    assert dec_calib.height == 720
    assert dec_calib.distortion_model == "plumb_bob"
    assert dec_calib.d == pytest.approx(d_vals)
    assert dec_calib.k == pytest.approx(calib.k)
    assert dec_calib.r == pytest.approx(calib.r)
    assert dec_calib.p == pytest.approx(calib.p)


def test_mcap_records_synchronized_camera_info(tmp_path: Path) -> None:
    cfg = default_mock_config(num_cameras=1)
    cfg.recording = RecordingConfig(
        mode="standalone",
        output_dir=str(tmp_path),
        write_mcap=True,
        write_mp4=False,
    )
    cfg.machines[0].storage_dir = str(tmp_path)
    cfg.machines[0].cameras[0].calibration_file = "configs/sample_calibration.yaml"

    agent = LocalAgent(cfg)
    agent.start()
    try:
        time.sleep(0.15)
        agent.start_recording(session_id="calib_test")
        time.sleep(0.35)
        summary = agent.stop_recording()
    finally:
        agent.stop()

    assert summary is not None and summary.mcap_path is not None
    img_stamps: list[int] = []
    info_stamps: list[int] = []
    with Path(summary.mcap_path).open("rb") as f:
        reader = make_reader(f)
        for schema, channel, msg in reader.iter_messages():
            assert schema is not None
            if channel.topic == "/cam/cam_0/compressed":
                img_stamps.append(msg.log_time)
            elif channel.topic == "/cam/cam_0/camera_info":
                assert schema.name == ROS2_CAMERA_INFO_SCHEMA_NAME
                stamp, fid, dec_cal = decode_camera_info_cdr(msg.data)
                assert stamp == msg.log_time
                assert fid == "cam_0_optical_frame"
                assert dec_cal.width == 1280
                info_stamps.append(msg.log_time)

    assert len(img_stamps) >= 5
    assert info_stamps == img_stamps


def test_camera_watchdog_auto_reconnects_on_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    attempts = {"count": 0}

    class _FlakyBackend(CameraBackend):
        def start(self, on_frame: FrameCallback) -> None:
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise RuntimeError("Simulated USB disconnect")
            self._running = True
            on_frame(
                CapturedFrame(
                    camera_id=self.config.id,
                    machine_id=self.machine_id,
                    seq=0,
                    wall_ns=time.time_ns(),
                    mono_ns=time.monotonic_ns(),
                    hw_pts_ns=None,
                    width=320,
                    height=240,
                    codec="jpeg",
                    data=b"\xff\xd8OK\xff\xd9",
                    frame_id="cam_flaky_optical_frame",
                    topic="/cam/cam_flaky/compressed",
                )
            )

        def stop(self) -> None:
            self._running = False

    monkeypatch.setattr(
        "cambridge.controller.local_agent.create_backend",
        lambda cfg, mid: _FlakyBackend(cfg, mid),
    )

    cfg = CamBridgeConfig(
        recording=RecordingConfig(output_dir=str(tmp_path)),
        watchdog=WatchdogConfig(
            enabled=True,
            stall_timeout_s=0.4,
            reconnect_interval_s=0.15,
        ),
        machines=[
            MachineConfig(
                id="local",
                storage_dir=str(tmp_path),
                cameras=[CameraConfig(id="cam_flaky", backend="mock")],
            )
        ],
    )

    agent = LocalAgent(cfg)
    agent.start()
    try:
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            stats = agent.get_runner("cam_flaky").get_stats()  # type: ignore[union-attr]
            if stats.status == "streaming" and stats.frames_captured >= 1 and stats.reconnects >= 1:
                break
            time.sleep(0.05)

        stats = agent.get_runner("cam_flaky").get_stats()  # type: ignore[union-attr]
        assert stats.status == "streaming"
        assert stats.frames_captured >= 1
        assert stats.reconnects >= 1
    finally:
        agent.stop()


def test_hardware_h264_encoder_produces_nal_units() -> None:
    enc = HardwareH264Encoder(width=320, height=240, fps=30.0, bit_rate=1_000_000)
    try:
        encoded = bytearray()
        for i in range(10):
            img = Image.new("RGB", (320, 240), (i * 20 % 255, 60, 140))
            encoded.extend(enc.encode_image(img))
        assert len(encoded) > 0
        # Annex-B H.264 start code (0x00000001 or 0x000001)
        assert b"\x00\x00\x01" in encoded or b"\x00\x00\x00\x01" in encoded
    finally:
        enc.close()


async def test_textual_tui_headless_recording(tmp_path: Path) -> None:
    cfg = default_mock_config(num_cameras=2)
    cfg.recording = RecordingConfig(
        mode="standalone",
        output_dir=str(tmp_path),
        write_mcap=True,
        write_mp4=False,
    )
    cfg.machines[0].storage_dir = str(tmp_path)

    agent = LocalAgent(cfg)
    agent.start()
    try:
        await asyncio.sleep(0.2)
        tui_app = CamBridgeTUI(controller=agent, poll_interval_s=0.15)
        async with tui_app.run_test() as pilot:
            await pilot.pause(0.25)
            # Press 'r' to start recording
            await pilot.press("r")
            await pilot.pause(0.4)
            assert agent.is_recording is True
            # Press 'r' again to stop recording
            await pilot.press("r")
            await pilot.pause(0.25)
            assert agent.is_recording is False

        mcap_files = list(tmp_path.rglob("*.mcap"))
        assert len(mcap_files) == 1
        assert mcap_files[0].stat().st_size > 0
    finally:
        agent.stop()

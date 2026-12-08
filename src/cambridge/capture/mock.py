"""Synthetic multi-camera backend for hardware-free testing and sync verification."""

from __future__ import annotations

import hashlib
import io
import math
import threading
import time
from datetime import datetime, timezone

from PIL import Image, ImageDraw

from cambridge.capture.base import CameraBackend, FrameCallback
from cambridge.config import CameraConfig
from cambridge.protocol import CameraDeviceInfo, CapturedFrame


def list_mock_devices(count: int = 3) -> list[CameraDeviceInfo]:
    """Return virtual mock camera entries for testing."""
    return [
        CameraDeviceInfo(
            backend="mock",
            device_id=f"mock://{i}",
            name=f"Synthetic Test Camera {i}",
            model_id="cambridge-mock-v1",
            transport_type="Virtual",
            supported_formats=["mjpeg 640x480@30", "mjpeg 1280x720@30", "mjpeg 1920x1080@30"],
        )
        for i in range(count)
    ]


class MockCameraBackend(CameraBackend):
    """Generates live timestamped JPEG frames with a moving wall-clock sync indicator."""

    def __init__(self, config: CameraConfig, machine_id: str) -> None:
        super().__init__(config, machine_id)
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        # Deterministic accent color per camera id
        digest = hashlib.sha256(config.id.encode("utf-8")).digest()
        self._accent = (80 + digest[0] % 150, 80 + digest[1] % 150, 80 + digest[2] % 150)

    def start(self, on_frame: FrameCallback) -> None:
        if self._running:
            return
        self._stop_event.clear()
        self._running = True
        self._thread = threading.Thread(
            target=self._run_loop,
            args=(on_frame,),
            name=f"mock-cam-{self.config.id}",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._running = False
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def _render_frame(self, seq: int, wall_ns: int) -> bytes:
        w, h = self.config.width, self.config.height
        img = Image.new("RGB", (w, h), (18, 22, 30))
        draw = ImageDraw.Draw(img)

        # Header bar with camera accent color
        bar_h = max(36, h // 10)
        draw.rectangle([(0, 0), (w, bar_h)], fill=self._accent)
        draw.text(
            (12, 10),
            f"{self.machine_id}/{self.config.id}  |  {w}x{h} @ {self.config.fps:.0f}fps  |  seq={seq}",
            fill=(255, 255, 255),
        )

        # Synchronized sweep bar driven by wall_ns (all mock cams align visually!)
        sec_frac = (wall_ns / 1e9) % 2.0
        phase = (math.sin(sec_frac * math.pi) + 1.0) * 0.5
        margin = 24
        track_y = h // 2
        track_w = max(40, w - 2 * margin)
        draw.rectangle(
            [(margin, track_y - 10), (margin + track_w, track_y + 10)],
            outline=(100, 116, 139),
            width=2,
        )
        marker_x = int(margin + phase * (track_w - 20))
        draw.rectangle(
            [(marker_x, track_y - 18), (marker_x + 20, track_y + 18)],
            fill=(56, 189, 248),
        )

        # Precise wall-clock timestamp overlay
        ts = datetime.fromtimestamp(wall_ns / 1e9, tz=timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S.%f"
        )[:-3]
        draw.text((margin, track_y + 36), f"UTC: {ts}", fill=(226, 232, 240))
        draw.text((margin, track_y + 56), f"wall_ns: {wall_ns}", fill=(148, 163, 184))
        draw.text(
            (margin, h - 28),
            f"topic: {self.config.topic}",
            fill=(148, 163, 184),
        )

        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=self.config.jpeg_quality)
        return buf.getvalue()

    def _run_loop(self, on_frame: FrameCallback) -> None:
        period_ns = int(1_000_000_000 / self.config.fps)
        next_deadline = time.monotonic_ns()
        seq = 0
        topic = self.config.topic or f"/cam/{self.config.id}/compressed"
        frame_id = self.config.frame_id or f"{self.config.id}_optical_frame"

        while not self._stop_event.is_set():
            now_mono = time.monotonic_ns()
            if now_mono < next_deadline:
                sleep_s = (next_deadline - now_mono) / 1e9
                if self._stop_event.wait(timeout=sleep_s):
                    break
                now_mono = time.monotonic_ns()

            wall_ns = time.time_ns()
            jpeg_bytes = self._render_frame(seq, wall_ns)
            frame = CapturedFrame(
                camera_id=self.config.id,
                machine_id=self.machine_id,
                seq=seq,
                wall_ns=wall_ns,
                mono_ns=now_mono,
                hw_pts_ns=now_mono,
                width=self.config.width,
                height=self.config.height,
                codec="jpeg",
                data=jpeg_bytes,
                frame_id=frame_id,
                topic=topic,
            )
            seq += 1
            on_frame(frame)

            next_deadline += period_ns
            # Prevent burst catch-up if thread was suspended
            if next_deadline < now_mono - period_ns:
                next_deadline = now_mono + period_ns

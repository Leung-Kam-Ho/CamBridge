"""Standalone multi-camera MKV/MP4 remuxer + frame timestamp JSONL sidecar writer.

Uses PyAV to remux compressed MJPEG/H.264 packets without re-encoding, while
recording exact nanosecond capture timestamps alongside each video stream.
"""

from __future__ import annotations

import json
import logging
import threading
from fractions import Fraction
from pathlib import Path
from typing import Any, TextIO

import av

from cambridge.protocol import CapturedFrame

logger = logging.getLogger(__name__)


class _SingleCameraVideoSink:
    """Zero-reencode PyAV packet muxer for a single camera."""

    def __init__(self, path: Path, width: int, height: int, fps: float, codec: str) -> None:
        self.path = path
        self._container: Any = av.open(str(path), mode="w")
        av_codec = "h264" if codec == "h264" else "mjpeg"
        self._stream: Any = self._container.add_stream(av_codec, rate=max(1, int(round(fps))))
        self._stream.width = width
        self._stream.height = height
        self._stream.pix_fmt = "yuv420p" if codec == "h264" else "yuvj420p"
        self._stream.time_base = Fraction(1, 1_000_000)  # microsecond PTS precision
        self._stream.codec_context.open()
        self._start_ns: int | None = None
        self._last_pts: int = -1
        self._frame_count = 0

    def write(self, frame: CapturedFrame) -> None:
        if self._start_ns is None:
            self._start_ns = frame.wall_ns
        pts_us = max(0, (frame.wall_ns - self._start_ns) // 1_000)
        if pts_us <= self._last_pts:
            pts_us = self._last_pts + 1
        self._last_pts = pts_us

        pkt = av.Packet(frame.data)
        pkt.pts = pts_us
        pkt.dts = pts_us
        pkt.time_base = self._stream.time_base
        pkt.stream = self._stream
        self._container.mux(pkt)
        self._frame_count += 1

    def close(self) -> None:
        try:
            self._container.close()
        except Exception:
            logger.exception("Error closing video container %s", self.path)


class Mp4CameraWriter:
    """Writes per-camera zero-reencode MP4 files plus a unified timestamps.jsonl sidecar."""

    def __init__(
        self,
        session_dir: str | Path,
        target_fps_map: dict[str, float] | None = None,
        segment_suffix: str = "",
    ) -> None:
        self.session_dir = Path(session_dir)
        self.session_dir.mkdir(parents=True, exist_ok=True)
        self._fps_map = target_fps_map or {}
        self._segment_suffix = segment_suffix
        self._sinks: dict[str, _SingleCameraVideoSink] = {}
        self._ts_path = self.session_dir / f"timestamps{segment_suffix}.jsonl"
        self._ts_file: TextIO = self._ts_path.open("w", encoding="utf-8")
        self._lock = threading.Lock()
        self._closed = False
        self._frame_count = 0

    @property
    def video_paths(self) -> list[Path]:
        return [sink.path for sink in self._sinks.values()]

    @property
    def timestamps_path(self) -> Path:
        return self._ts_path

    def write_frame(self, frame: CapturedFrame) -> None:
        with self._lock:
            if self._closed:
                return
            sink = self._sinks.get(frame.camera_id)
            if sink is None:
                out_file = self.session_dir / f"{frame.camera_id}{self._segment_suffix}.mp4"
                fps = self._fps_map.get(frame.camera_id, 30.0)
                sink = _SingleCameraVideoSink(
                    path=out_file,
                    width=frame.width,
                    height=frame.height,
                    fps=fps,
                    codec=frame.codec,
                )
                self._sinks[frame.camera_id] = sink

            sink.write(frame)
            record = {
                "camera_id": frame.camera_id,
                "machine_id": frame.machine_id,
                "seq": frame.seq,
                "wall_ns": frame.wall_ns,
                "mono_ns": frame.mono_ns,
                "hw_pts_ns": frame.hw_pts_ns,
                "width": frame.width,
                "height": frame.height,
                "codec": frame.codec,
                "bytes": len(frame.data),
            }
            self._ts_file.write(json.dumps(record) + "\n")
            self._frame_count += 1

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            for sink in self._sinks.values():
                sink.close()
            self._ts_file.flush()
            self._ts_file.close()

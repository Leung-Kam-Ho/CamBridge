"""Asynchronous recording session manager coordinating MCAP and MP4+JSONL writers."""

from __future__ import annotations

import json
import logging
import queue
import threading
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

from cambridge.calibration import CameraCalibration
from cambridge.config import RecordingConfig
from cambridge.protocol import CapturedFrame
from cambridge.recorder.mcap_writer import McapCameraWriter
from cambridge.recorder.mp4_writer import Mp4CameraWriter
from cambridge.recorder.ros2_metadata import write_ros2_bag_metadata

logger = logging.getLogger(__name__)


@dataclass
class SessionSummary:
    """Metadata summary returned when a recording session completes."""

    session_id: str
    machine_id: str
    session_dir: str
    started_wall_ns: int
    stopped_wall_ns: int
    duration_s: float
    frames_written: int
    frames_dropped: int
    per_camera_frames: dict[str, int] = field(default_factory=dict)
    mcap_path: str | None = None
    mp4_paths: list[str] = field(default_factory=list)
    timestamps_path: str | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "session_id": self.session_id,
            "machine_id": self.machine_id,
            "session_dir": self.session_dir,
            "started_wall_ns": self.started_wall_ns,
            "stopped_wall_ns": self.stopped_wall_ns,
            "duration_s": round(self.duration_s, 3),
            "frames_written": self.frames_written,
            "frames_dropped": self.frames_dropped,
            "per_camera_frames": self.per_camera_frames,
            "mcap_path": self.mcap_path,
            "mp4_paths": self.mp4_paths,
            "timestamps_path": self.timestamps_path,
        }


def make_session_id(prefix: str = "session") -> str:
    """Create a sortable UTC timestamped session identifier."""
    ts = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
    return f"{prefix}_{ts}"


class SessionRecorder:
    """Decoupled disk writer consuming CapturedFrames via a bounded queue."""

    def __init__(
        self,
        session_id: str,
        machine_id: str,
        recording_config: RecordingConfig,
        target_fps_map: dict[str, float] | None = None,
        max_queue_size: int = 256,
        start_barrier_ns: int | None = None,
        calibrations: dict[str, tuple[str, CameraCalibration]] | None = None,
    ) -> None:
        self.session_id = session_id
        self.machine_id = machine_id
        self.recording_config = recording_config
        self.start_barrier_ns = start_barrier_ns

        self.session_dir = Path(recording_config.output_dir) / session_id
        self.session_dir.mkdir(parents=True, exist_ok=True)

        self._started_wall_ns = time.time_ns()
        self._started_mono_ns = time.monotonic_ns()
        self._queue: queue.Queue[CapturedFrame | None] = queue.Queue(maxsize=max_queue_size)
        self._frames_written = 0
        self._frames_dropped = 0
        self._per_camera_frames: dict[str, int] = {}
        self._stopped = False

        self._mcap_writer: McapCameraWriter | None = None
        if recording_config.write_mcap:
            mcap_file = self.session_dir / f"{session_id}_{machine_id}.mcap"
            self._mcap_writer = McapCameraWriter(
                output_path=mcap_file,
                compression=recording_config.mcap_compression,
                metadata={
                    "session_id": session_id,
                    "machine_id": machine_id,
                    "started_wall_ns": str(self._started_wall_ns),
                    "mode": recording_config.mode,
                },
                calibrations=calibrations,
            )

        self._mp4_writer: Mp4CameraWriter | None = None
        if recording_config.write_mp4:
            self._mp4_writer = Mp4CameraWriter(
                session_dir=self.session_dir,
                target_fps_map=target_fps_map,
            )

        self._worker = threading.Thread(
            target=self._writer_loop,
            name=f"recorder-{session_id}",
            daemon=True,
        )
        self._worker.start()

    @property
    def frames_written(self) -> int:
        return self._frames_written

    @property
    def frames_dropped(self) -> int:
        return self._frames_dropped

    @property
    def elapsed_s(self) -> float:
        return (time.monotonic_ns() - self._started_mono_ns) / 1e9

    def status(self) -> dict[str, object]:
        """Return live recording status dictionary for UI telemetry."""
        return {
            "session_id": self.session_id,
            "machine_id": self.machine_id,
            "session_dir": str(self.session_dir),
            "elapsed_s": round(self.elapsed_s, 2),
            "frames_written": self._frames_written,
            "frames_dropped": self._frames_dropped,
            "per_camera_frames": dict(self._per_camera_frames),
        }

    def submit(self, frame: CapturedFrame) -> bool:
        """Non-blocking enqueue of a frame for disk writing. Returns False if dropped."""
        if self._stopped:
            return False
        if self.start_barrier_ns is not None and frame.wall_ns < self.start_barrier_ns:
            return True
        try:
            self._queue.put_nowait(frame)
            return True
        except queue.Full:
            self._frames_dropped += 1
            return False

    def _writer_loop(self) -> None:
        while True:
            frame = self._queue.get()
            if frame is None:
                self._queue.task_done()
                break
            try:
                if self._mcap_writer is not None:
                    self._mcap_writer.write_frame(frame)
                if self._mp4_writer is not None:
                    self._mp4_writer.write_frame(frame)
                self._frames_written += 1
                self._per_camera_frames[frame.camera_id] = (
                    self._per_camera_frames.get(frame.camera_id, 0) + 1
                )
            except Exception:
                logger.exception("Error writing frame from %s", frame.camera_id)
                self._frames_dropped += 1
            finally:
                self._queue.task_done()

    def stop(self) -> SessionSummary:
        """Flush queued frames, close all output files, and write manifest JSON."""
        if not self._stopped:
            self._stopped = True
            self._queue.put(None)
            self._worker.join(timeout=10.0)

        if self._mcap_writer is not None:
            self._mcap_writer.close()
            try:
                write_ros2_bag_metadata(self._mcap_writer.output_path)
            except Exception:
                logger.exception("Failed writing ROS 2 metadata.yaml")
        if self._mp4_writer is not None:
            self._mp4_writer.close()

        stopped_wall_ns = time.time_ns()
        duration_s = max(0.0, (time.monotonic_ns() - self._started_mono_ns) / 1e9)
        summary = SessionSummary(
            session_id=self.session_id,
            machine_id=self.machine_id,
            session_dir=str(self.session_dir),
            started_wall_ns=self._started_wall_ns,
            stopped_wall_ns=stopped_wall_ns,
            duration_s=duration_s,
            frames_written=self._frames_written,
            frames_dropped=self._frames_dropped,
            per_camera_frames=dict(self._per_camera_frames),
            mcap_path=str(self._mcap_writer.output_path) if self._mcap_writer else None,
            mp4_paths=[str(p) for p in self._mp4_writer.video_paths] if self._mp4_writer else [],
            timestamps_path=str(self._mp4_writer.timestamps_path) if self._mp4_writer else None,
        )
        manifest_path = self.session_dir / f"session_manifest_{self.machine_id}.json"
        manifest_path.write_text(json.dumps(summary.to_dict(), indent=2), encoding="utf-8")
        return summary

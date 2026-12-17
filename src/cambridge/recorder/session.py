"""Asynchronous recording session manager with optional rolling crash-safe auto-save."""

from __future__ import annotations

import errno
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
from cambridge.storage import read_storage_status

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
    mcap_paths: list[str] = field(default_factory=list)
    mp4_paths: list[str] = field(default_factory=list)
    timestamps_path: str | None = None
    segments_saved: int = 0
    storage_full: bool = False
    stop_reason: str | None = None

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
            "mcap_paths": self.mcap_paths,
            "mp4_paths": self.mp4_paths,
            "timestamps_path": self.timestamps_path,
            "segments_saved": self.segments_saved,
            "storage_full": self.storage_full,
            "stop_reason": self.stop_reason,
        }


def make_session_id(prefix: str = "session") -> str:
    """Create a sortable UTC timestamped session identifier."""
    ts = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
    return f"{prefix}_{ts}"


class SessionRecorder:
    """Decoupled disk writer supporting crash-safe rolling segment auto-save."""

    def __init__(
        self,
        session_id: str,
        machine_id: str,
        recording_config: RecordingConfig,
        target_fps_map: dict[str, float] | None = None,
        max_queue_size: int = 256,
        start_barrier_ns: int | None = None,
        calibrations: dict[str, tuple[str, CameraCalibration]] | None = None,
        storage_check_interval_s: float = 1.0,
    ) -> None:
        self.session_id = session_id
        self.machine_id = machine_id
        self.recording_config = recording_config
        self.start_barrier_ns = start_barrier_ns
        self._target_fps_map = target_fps_map
        self._calibrations = calibrations
        self._storage_check_interval_s = max(0.05, storage_check_interval_s)

        self.session_dir = Path(recording_config.output_dir) / session_id
        self.session_dir.mkdir(parents=True, exist_ok=True)

        self._started_wall_ns = time.time_ns()
        self._started_mono_ns = time.monotonic_ns()
        self._queue: queue.Queue[CapturedFrame | None] = queue.Queue(maxsize=max_queue_size)
        self._frames_written = 0
        self._frames_dropped = 0
        self._bytes_written = 0
        self._per_camera_frames: dict[str, int] = {}
        self._stopped = False
        self._storage_full = False
        self._stop_reason: str | None = None
        self._stopped_mono_ns: int | None = None
        self._last_storage_check_mono = 0.0
        self._finalize_lock = threading.Lock()

        self._segment_duration_ns: int | None = (
            int(recording_config.segment_duration_s * 1_000_000_000)
            if recording_config.segment_duration_s
            else None
        )
        self._segment_index = 0
        self._segment_frames = 0
        self._segment_started_mono_ns = self._started_mono_ns
        self._saved_mcap_paths: list[str] = []
        self._saved_mp4_paths: list[str] = []
        self._saved_ts_paths: list[str] = []

        self._mcap_writer: McapCameraWriter | None = None
        self._mp4_writer: Mp4CameraWriter | None = None
        self._open_segment(0)

        self._worker = threading.Thread(
            target=self._writer_loop,
            name=f"recorder-{session_id}",
            daemon=True,
        )
        self._worker.start()

    def _open_segment(self, seg_idx: int) -> None:
        seg_suffix = f"_seg{seg_idx:04d}" if self._segment_duration_ns is not None else ""
        self._segment_index = seg_idx
        self._segment_frames = 0
        self._segment_started_mono_ns = time.monotonic_ns()

        if self.recording_config.write_mcap:
            mcap_file = self.session_dir / f"{self.session_id}_{self.machine_id}{seg_suffix}.mcap"
            self._mcap_writer = McapCameraWriter(
                output_path=mcap_file,
                compression=self.recording_config.mcap_compression,
                metadata={
                    "session_id": self.session_id,
                    "machine_id": self.machine_id,
                    "segment_index": str(seg_idx),
                    "started_wall_ns": str(time.time_ns()),
                    "mode": self.recording_config.mode,
                },
                calibrations=self._calibrations,
            )

        if self.recording_config.write_mp4:
            self._mp4_writer = Mp4CameraWriter(
                session_dir=self.session_dir,
                target_fps_map=self._target_fps_map,
                segment_suffix=seg_suffix,
            )

    def _finalize_current_segment(self) -> None:
        with self._finalize_lock:
            if self._mcap_writer is not None:
                mcap_path = self._mcap_writer.output_path
                has_data = self._mcap_writer.message_count > 0
                try:
                    self._mcap_writer.close()
                except Exception:
                    logger.exception("Error finalizing MCAP segment %s", mcap_path)
                self._mcap_writer = None
                if has_data or not self._saved_mcap_paths:
                    self._saved_mcap_paths.append(str(mcap_path))
                    try:
                        write_ros2_bag_metadata(mcap_path)
                    except Exception:
                        logger.exception("Failed writing ROS 2 metadata.yaml for %s", mcap_path)
                else:
                    try:
                        mcap_path.unlink(missing_ok=True)
                    except OSError:
                        pass

            if self._mp4_writer is not None:
                vid_paths = [str(p) for p in self._mp4_writer.video_paths]
                ts_path = str(self._mp4_writer.timestamps_path)
                try:
                    self._mp4_writer.close()
                except Exception:
                    logger.exception("Error finalizing MP4 segment for %s", self.session_id)
                self._mp4_writer = None
                self._saved_mp4_paths.extend(vid_paths)
                if Path(ts_path).exists() and Path(ts_path).stat().st_size > 0:
                    self._saved_ts_paths.append(ts_path)

            # Persist rolling manifest immediately so crash recovery knows every finalized segment
            self._write_checkpoint_manifest()

    def _write_checkpoint_manifest(self) -> None:
        manifest_path = self.session_dir / f"session_manifest_{self.machine_id}.json"
        doc = {
            "session_id": self.session_id,
            "machine_id": self.machine_id,
            "session_dir": str(self.session_dir),
            "started_wall_ns": self._started_wall_ns,
            "updated_wall_ns": time.time_ns(),
            "frames_written": self._frames_written,
            "frames_dropped": self._frames_dropped,
            "segments_saved": len(self._saved_mcap_paths) or len(self._saved_mp4_paths),
            "mcap_paths": list(self._saved_mcap_paths),
            "mp4_paths": list(self._saved_mp4_paths),
        }
        try:
            manifest_path.write_text(json.dumps(doc, indent=2), encoding="utf-8")
        except OSError:
            logger.debug("Could not update checkpoint manifest at %s", manifest_path)

    @property
    def frames_written(self) -> int:
        return self._frames_written

    @property
    def frames_dropped(self) -> int:
        return self._frames_dropped

    @property
    def segments_saved(self) -> int:
        return len(self._saved_mcap_paths)

    @property
    def bytes_written(self) -> int:
        return self._bytes_written

    @property
    def storage_full(self) -> bool:
        return self._storage_full

    @property
    def stop_reason(self) -> str | None:
        return self._stop_reason

    @property
    def is_active(self) -> bool:
        return not self._stopped

    @property
    def elapsed_s(self) -> float:
        end_ns = (
            self._stopped_mono_ns if self._stopped_mono_ns is not None else time.monotonic_ns()
        )
        return max(0.0, (end_ns - self._started_mono_ns) / 1e9)

    @property
    def write_bytes_per_s(self) -> float:
        if self._stopped:
            return 0.0
        elapsed = self.elapsed_s
        return (self._bytes_written / elapsed) if elapsed > 0.25 else 0.0

    def status(self) -> dict[str, object]:
        """Return live recording status dictionary for UI telemetry."""
        return {
            "active": self.is_active,
            "session_id": self.session_id,
            "machine_id": self.machine_id,
            "session_dir": str(self.session_dir),
            "elapsed_s": round(self.elapsed_s, 2),
            "frames_written": self._frames_written,
            "frames_dropped": self._frames_dropped,
            "segments_saved": self.segments_saved,
            "segment_duration_s": self.recording_config.segment_duration_s,
            "per_camera_frames": dict(self._per_camera_frames),
            "storage_full": self._storage_full,
            "stop_reason": self._stop_reason,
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

    def _check_storage_headroom(self, *, force: bool = False) -> bool:
        """Return True if disk space is sufficient; otherwise cleanly stop this recorder."""
        min_free_gb = self.recording_config.min_free_gb
        if min_free_gb <= 0:
            return True
        now = time.monotonic()
        if not force and (now - self._last_storage_check_mono) < self._storage_check_interval_s:
            return True
        self._last_storage_check_mono = now
        st = read_storage_status(
            self.session_dir,
            min_free_gb=min_free_gb,
            warn_free_gb=self.recording_config.warn_free_gb,
        )
        if st.available and st.free_gb <= min_free_gb:
            reason = (
                f"Storage full ({st.free_gb:.2f} GB free <= {min_free_gb:.1f} GB reserve) — "
                f"stopped recording on {self.machine_id}"
            )
            self._trigger_storage_full_stop(reason)
            return False
        return True

    def _trigger_storage_full_stop(self, reason: str) -> None:
        if self._storage_full:
            return
        self._storage_full = True
        self._stop_reason = reason
        self._stopped = True
        self._stopped_mono_ns = time.monotonic_ns()
        logger.error("%s", reason)
        self._finalize_current_segment()

    def _maybe_roll_segment(self) -> bool:
        if self._segment_duration_ns is None or self._segment_frames == 0:
            return True
        if (time.monotonic_ns() - self._segment_started_mono_ns) >= self._segment_duration_ns:
            next_idx = self._segment_index + 1
            self._finalize_current_segment()
            if not self._check_storage_headroom(force=True):
                return False
            self._open_segment(next_idx)
            logger.info(
                "Auto-saved segment %d for session %s on %s (rolling to seg%04d)",
                next_idx - 1,
                self.session_id,
                self.machine_id,
                next_idx,
            )
        return True

    def _writer_loop(self) -> None:
        while True:
            frame = self._queue.get()
            if frame is None:
                self._queue.task_done()
                break
            try:
                if self._storage_full:
                    continue
                if not self._check_storage_headroom():
                    continue
                if not self._maybe_roll_segment():
                    continue
                if self._mcap_writer is not None:
                    self._mcap_writer.write_frame(frame)
                if self._mp4_writer is not None:
                    self._mp4_writer.write_frame(frame)
                self._frames_written += 1
                self._segment_frames += 1
                self._bytes_written += len(frame.data)
                self._per_camera_frames[frame.camera_id] = (
                    self._per_camera_frames.get(frame.camera_id, 0) + 1
                )
            except OSError as exc:
                if exc.errno == errno.ENOSPC:
                    self._trigger_storage_full_stop(
                        f"Disk full (ENOSPC) — stopped recording on {self.machine_id}"
                    )
                else:
                    logger.exception("OS error writing frame from %s", frame.camera_id)
                    self._frames_dropped += 1
            except Exception:
                logger.exception("Error writing frame from %s", frame.camera_id)
                self._frames_dropped += 1
            finally:
                self._queue.task_done()

    def stop(self) -> SessionSummary:
        """Flush queued frames, close all output files, and write final manifest JSON."""
        if not self._stopped:
            self._stopped = True
            self._stopped_mono_ns = time.monotonic_ns()
        if self._worker.is_alive():
            self._queue.put(None)
            self._worker.join(timeout=10.0)

        self._finalize_current_segment()

        stopped_wall_ns = time.time_ns()
        duration_s = self.elapsed_s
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
            mcap_path=self._saved_mcap_paths[0] if self._saved_mcap_paths else None,
            mcap_paths=list(self._saved_mcap_paths),
            mp4_paths=list(self._saved_mp4_paths),
            timestamps_path=self._saved_ts_paths[0] if self._saved_ts_paths else None,
            segments_saved=len(self._saved_mcap_paths),
            storage_full=self._storage_full,
            stop_reason=self._stop_reason,
        )
        manifest_path = self.session_dir / f"session_manifest_{self.machine_id}.json"
        try:
            manifest_path.write_text(json.dumps(summary.to_dict(), indent=2), encoding="utf-8")
        except OSError:
            logger.debug("Could not write final manifest at %s", manifest_path)
        return summary

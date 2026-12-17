"""Single-machine multi-camera capture manager and synchronized session controller."""

from __future__ import annotations

import logging
import threading
import time
from collections import deque
from collections.abc import Callable

from cambridge.calibration import CameraCalibration, load_calibration_yaml
from cambridge.capture import CameraBackend, create_backend
from cambridge.config import CamBridgeConfig, CameraConfig, MachineConfig, RecordingConfig
from cambridge.protocol import CameraStats, CapturedFrame
from cambridge.recorder import SessionRecorder, SessionSummary
from cambridge.recorder.session import make_session_id
from cambridge.storage import has_sufficient_space, read_storage_status

logger = logging.getLogger(__name__)


class CameraRunner:
    """Wraps a single CameraBackend with live telemetry, latest-frame cache, and fan-out."""

    def __init__(
        self,
        config: CameraConfig,
        machine_id: str,
        on_frame_sink: Callable[[CapturedFrame], None] | None = None,
    ) -> None:
        self.config = config
        self.machine_id = machine_id
        self._sink = on_frame_sink
        self._backend: CameraBackend | None = None

        self._lock = threading.Lock()
        self._frame_cond = threading.Condition(self._lock)
        self._latest_frame: CapturedFrame | None = None
        self._latest_seq: int = -1

        self._status: str = "idle"
        self._error: str | None = None
        self._frames_captured = 0
        self._recorder_dropped = 0
        self._reconnects = 0
        self._started_mono: float = 0.0
        self._last_frame_mono: float = 0.0
        self._last_reconnect_attempt_mono: float = 0.0
        self._recent_times: deque[int] = deque(maxlen=120)
        self._recent_bytes: deque[tuple[int, int]] = deque(maxlen=120)

    def start(self) -> None:
        now = time.monotonic()
        with self._lock:
            self._status = "starting"
            self._error = None
            self._started_mono = now
            self._last_frame_mono = 0.0
            self._last_reconnect_attempt_mono = now
        try:
            backend = create_backend(self.config, self.machine_id)
            self._backend = backend
            backend.start(self._on_frame)
            with self._lock:
                self._status = "streaming"
        except Exception as exc:
            logger.exception("Failed to start camera %s", self.config.id)
            with self._lock:
                self._status = "error"
                self._error = str(exc)

    def restart(self, reason: str) -> None:
        """Stop a failed or stalled camera backend and attempt clean recovery."""
        logger.warning("Reconnecting camera %s (%s)", self.config.id, reason)
        backend = self._backend
        self._backend = None
        if backend is not None:
            try:
                backend.stop()
            except Exception:
                logger.debug("Error stopping stalled camera %s during reconnect", self.config.id)
        with self._lock:
            self._reconnects += 1
            self._status = "reconnecting"
            self._error = reason
            self._last_reconnect_attempt_mono = time.monotonic()
        self.start()

    def needs_reconnect(self, stall_timeout_s: float, reconnect_interval_s: float) -> str | None:
        """Return a reason string if this camera is stalled or errored and ready to retry."""
        now = time.monotonic()
        with self._lock:
            if self._status in ("idle", "stopped"):
                return None
            if (now - self._last_reconnect_attempt_mono) < reconnect_interval_s:
                return None
            if self._status == "error":
                return self._error or "backend error"
            ref_t = self._last_frame_mono if self._last_frame_mono > 0 else self._started_mono
            if ref_t > 0 and (now - ref_t) >= stall_timeout_s:
                return f"no frames for {now - ref_t:.1f}s"
            return None

    def stop(self) -> None:
        backend = self._backend
        self._backend = None
        if backend is not None:
            try:
                backend.stop()
            except Exception:
                logger.exception("Error stopping camera %s", self.config.id)
        with self._lock:
            self._status = "stopped"
            self._frame_cond.notify_all()

    def record_drop(self) -> None:
        with self._lock:
            self._recorder_dropped += 1

    def _on_frame(self, frame: CapturedFrame) -> None:
        now_mono = frame.mono_ns
        with self._lock:
            self._latest_frame = frame
            self._latest_seq = frame.seq
            self._frames_captured += 1
            self._last_frame_mono = time.monotonic()
            self._recent_times.append(now_mono)
            self._recent_bytes.append((now_mono, len(frame.data)))
            if self._status in ("starting", "reconnecting"):
                self._status = "streaming"
                self._error = None
            self._frame_cond.notify_all()

        if self._sink is not None:
            self._sink(frame)

    def get_latest_frame(self) -> CapturedFrame | None:
        with self._lock:
            return self._latest_frame

    def wait_for_next_frame(self, last_seq: int, timeout: float = 1.0) -> CapturedFrame | None:
        with self._frame_cond:
            if self._latest_seq > last_seq and self._latest_frame is not None:
                return self._latest_frame
            self._frame_cond.wait(timeout=timeout)
            if self._latest_seq > last_seq and self._latest_frame is not None:
                return self._latest_frame
            return None

    def get_stats(self, is_recording: bool = False) -> CameraStats:
        now_mono = time.monotonic_ns()
        window_ns = 1_500_000_000  # 1.5s sliding window
        with self._lock:
            while self._recent_times and now_mono - self._recent_times[0] > window_ns:
                self._recent_times.popleft()
            while self._recent_bytes and now_mono - self._recent_bytes[0][0] > window_ns:
                self._recent_bytes.popleft()

            actual_fps = 0.0
            if len(self._recent_times) >= 2:
                span_s = (self._recent_times[-1] - self._recent_times[0]) / 1e9
                if span_s > 0.05:
                    actual_fps = (len(self._recent_times) - 1) / span_s
            elif len(self._recent_times) == 1 and now_mono - self._recent_times[0] < 1_000_000_000:
                actual_fps = 1.0

            bw_mbps = 0.0
            if len(self._recent_bytes) >= 2:
                span_s = (self._recent_bytes[-1][0] - self._recent_bytes[0][0]) / 1e9
                if span_s > 0.05:
                    total_bytes = sum(b for _, b in self._recent_bytes)
                    bw_mbps = (total_bytes * 8.0) / (span_s * 1_000_000.0)

            backend_drops = self._backend.backend_dropped_frames if self._backend else 0
            total_drops = self._recorder_dropped + backend_drops
            denom = self._frames_captured + total_drops
            drop_pct = (100.0 * total_drops / denom) if denom > 0 else 0.0

            status = self._status
            if is_recording and status == "streaming":
                status = "recording"

            latest = self._latest_frame
            return CameraStats(
                camera_id=self.config.id,
                machine_id=self.machine_id,
                name=self.config.name or self.config.id,
                topic=self.config.topic or f"/cam/{self.config.id}/compressed",
                backend=self.config.backend,
                status=status,  # type: ignore[arg-type]
                target_fps=self.config.fps,
                actual_fps=actual_fps,
                frames_captured=self._frames_captured,
                frames_dropped=total_drops,
                drop_rate_pct=drop_pct,
                bandwidth_mbps=bw_mbps,
                reconnects=self._reconnects,
                width=latest.width if latest else self.config.width,
                height=latest.height if latest else self.config.height,
                codec=latest.codec if latest else self.config.pixel_format,
                last_wall_ns=latest.wall_ns if latest else 0,
                error=self._error,
            )


class LocalAgent:
    """Runs all configured cameras on a host and coordinates synchronized local recording."""

    def __init__(
        self,
        config: CamBridgeConfig,
        machine_id: str | None = None,
        on_frame_hook: Callable[[CapturedFrame], None] | None = None,
    ) -> None:
        self.config = config
        self.machine: MachineConfig = config.get_machine(machine_id)
        self._lock = threading.Lock()
        self._recorder: SessionRecorder | None = None
        self._recent_sessions: deque[SessionSummary] = deque(maxlen=20)
        self._runners: dict[str, CameraRunner] = {}
        self._calibrations: dict[str, tuple[str, CameraCalibration]] = {}
        self._on_frame_hook = on_frame_hook
        self._watchdog_stop = threading.Event()
        self._watchdog_thread: threading.Thread | None = None
        self._storage_cache: dict[str, object] | None = None
        self._last_storage_check = 0.0

        for cam_cfg in self.machine.cameras:
            if cam_cfg.enabled:
                self._runners[cam_cfg.id] = CameraRunner(
                    config=cam_cfg,
                    machine_id=self.machine.id,
                    on_frame_sink=self._dispatch_frame,
                )
                if cam_cfg.calibration_file:
                    try:
                        calib = load_calibration_yaml(cam_cfg.calibration_file)
                        info_topic = cam_cfg.camera_info_topic or f"/cam/{cam_cfg.id}/camera_info"
                        self._calibrations[cam_cfg.id] = (info_topic, calib)
                    except Exception:
                        logger.exception(
                            "Failed loading calibration file '%s' for camera %s",
                            cam_cfg.calibration_file,
                            cam_cfg.id,
                        )

    @property
    def camera_ids(self) -> list[str]:
        return list(self._runners.keys())

    @property
    def is_recording(self) -> bool:
        with self._lock:
            return self._recorder is not None

    def get_runner(self, camera_id: str) -> CameraRunner | None:
        return self._runners.get(camera_id)

    def start(self) -> None:
        """Start all configured camera capture streams and auto-reconnect watchdog."""
        for runner in self._runners.values():
            runner.start()
        if self.config.watchdog.enabled and self._watchdog_thread is None:
            self._watchdog_stop.clear()
            self._watchdog_thread = threading.Thread(
                target=self._watchdog_loop,
                name=f"cam-watchdog-{self.machine.id}",
                daemon=True,
            )
            self._watchdog_thread.start()

    def _watchdog_loop(self) -> None:
        stall_s = self.config.watchdog.stall_timeout_s
        retry_s = self.config.watchdog.reconnect_interval_s
        poll_s = min(0.5, retry_s)
        while not self._watchdog_stop.is_set():
            for runner in self._runners.values():
                if self._watchdog_stop.is_set():
                    break
                reason = runner.needs_reconnect(
                    stall_timeout_s=stall_s,
                    reconnect_interval_s=retry_s,
                )
                if reason is not None:
                    runner.restart(reason)
            self._watchdog_stop.wait(timeout=poll_s)

    def stop(self) -> None:
        """Stop watchdog, active recording (if any), and all camera capture streams."""
        self._watchdog_stop.set()
        if self._watchdog_thread is not None:
            self._watchdog_thread.join(timeout=2.0)
            self._watchdog_thread = None
        if self.is_recording:
            self.stop_recording()
        for runner in self._runners.values():
            runner.stop()

    def _dispatch_frame(self, frame: CapturedFrame) -> None:
        recorder = self._recorder
        if recorder is not None and not recorder.storage_full:
            ok = recorder.submit(frame)
            if not ok and not recorder.storage_full:
                runner = self._runners.get(frame.camera_id)
                if runner is not None:
                    runner.record_drop()
        if self._on_frame_hook is not None:
            try:
                self._on_frame_hook(frame)
            except Exception:
                logger.exception("Error in LocalAgent frame hook")

    def _storage_dir(self) -> str:
        return self.machine.storage_dir or self.config.recording.output_dir

    def _read_storage(self, *, force: bool = False) -> dict[str, object]:
        now = time.monotonic()
        if not force and self._storage_cache is not None and (now - self._last_storage_check) < 1.0:
            return self._storage_cache
        recorder = self._recorder
        rate = recorder.write_bytes_per_s if (recorder is not None and recorder.is_active) else 0.0
        st = read_storage_status(
            self._storage_dir(),
            min_free_gb=self.config.recording.min_free_gb,
            warn_free_gb=self.config.recording.warn_free_gb,
            write_bytes_per_s=rate,
        ).to_dict()
        self._storage_cache = st
        self._last_storage_check = now
        return st

    def start_recording(
        self,
        session_id: str | None = None,
        write_mcap: bool | None = None,
        write_mp4: bool | None = None,
        start_barrier_ns: int | None = None,
        segment_duration_s: float | None = None,
    ) -> str:
        """Begin synchronized recording across all cameras on this machine."""
        with self._lock:
            if self._recorder is not None:
                return self._recorder.session_id

            output_dir = self._storage_dir()
            ok_space, st = has_sufficient_space(
                output_dir,
                min_free_gb=self.config.recording.min_free_gb,
                warn_free_gb=self.config.recording.warn_free_gb,
            )
            if not ok_space:
                raise RuntimeError(
                    f"Insufficient disk space on {self.machine.id} "
                    f"({st.free_gb:.2f} GB free <= {self.config.recording.min_free_gb:.1f} GB "
                    f"reserve at '{output_dir}')."
                )

            sid = session_id or make_session_id(self.config.session_prefix)
            if segment_duration_s is None:
                seg_dur = self.config.recording.segment_duration_s
            elif segment_duration_s <= 0:
                seg_dur = None
            else:
                seg_dur = segment_duration_s

            rec_cfg = RecordingConfig(
                mode=self.config.recording.mode,
                output_dir=output_dir,
                write_mcap=(self.config.recording.write_mcap if write_mcap is None else write_mcap),
                write_mp4=self.config.recording.write_mp4 if write_mp4 is None else write_mp4,
                mcap_compression=self.config.recording.mcap_compression,
                segment_duration_s=seg_dur,
                min_free_gb=self.config.recording.min_free_gb,
                warn_free_gb=self.config.recording.warn_free_gb,
            )
            fps_map = {cid: r.config.fps for cid, r in self._runners.items()}
            self._recorder = SessionRecorder(
                session_id=sid,
                machine_id=self.machine.id,
                recording_config=rec_cfg,
                target_fps_map=fps_map,
                start_barrier_ns=start_barrier_ns,
                calibrations=self._calibrations,
            )
            logger.info("Started recording session %s", sid)
            return sid

    def stop_recording(self) -> SessionSummary | None:
        """Stop active recording, flush files, and return the SessionSummary."""
        with self._lock:
            recorder = self._recorder
            self._recorder = None
        if recorder is None:
            return None
        summary = recorder.stop()
        self._recent_sessions.appendleft(summary)
        logger.info(
            "Stopped recording session %s (%d frames, %d dropped)",
            summary.session_id,
            summary.frames_written,
            summary.frames_dropped,
        )
        return summary

    def get_snapshot(self) -> dict[str, object]:
        """Return full JSON-serializable telemetry snapshot for the Web UI / API."""
        recorder = self._recorder
        is_rec = recorder is not None and recorder.is_active
        storage_full = bool(recorder is not None and recorder.storage_full)
        stop_reason = recorder.stop_reason if recorder is not None else None
        cameras = [r.get_stats(is_recording=is_rec).to_dict() for r in self._runners.values()]
        need_refresh = storage_full and (
            self._storage_cache is None or self._storage_cache.get("status") != "critical"
        )
        storage = dict(self._read_storage(force=need_refresh))
        if storage_full:
            storage["status"] = "critical"
        alerts = [stop_reason] if stop_reason else []
        return {
            "machine_id": self.machine.id,
            "host": self.machine.host,
            "mode": self.config.recording.mode,
            "storage": {**storage, "alerts": alerts},
            "clock": {
                "wall_ns": time.time_ns(),
                "offset_ms": 0.0,
                "status": "ok",
                "source": "local_host",
            },
            "recording": {
                "active": is_rec,
                "session_id": recorder.session_id if recorder else None,
                "elapsed_s": round(recorder.elapsed_s, 2) if recorder else 0.0,
                "frames_written": recorder.frames_written if recorder else 0,
                "frames_dropped": recorder.frames_dropped if recorder else 0,
                "segments_saved": recorder.segments_saved if recorder else 0,
                "segment_duration_s": (
                    recorder.recording_config.segment_duration_s
                    if recorder
                    else self.config.recording.segment_duration_s
                ),
                "output_dir": self._storage_dir(),
                "write_mcap": self.config.recording.write_mcap,
                "write_mp4": self.config.recording.write_mp4,
                "storage_full": storage_full,
                "stop_reason": stop_reason,
            },
            "ros2": {
                "enabled": self.config.ros2.enabled,
                "topics": self.config.ros2.topics,
            },
            "cameras": cameras,
            "recent_sessions": [s.to_dict() for s in self._recent_sessions],
        }

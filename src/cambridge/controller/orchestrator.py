"""Multi-host controller orchestrating synchronized capture, clock sync, and MCAP merging."""

from __future__ import annotations

import json
import logging
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from cambridge.clock import ClockHealth, probe_remote_clock
from cambridge.config import CamBridgeConfig
from cambridge.controller.remote_agent import DistributedAgent
from cambridge.protocol import CapturedFrame, decode_frame_packet
from cambridge.recorder import merge_mcap_files
from cambridge.recorder.session import make_session_id
from cambridge.transport import ZenohBus

logger = logging.getLogger(__name__)

_OFFLINE_TIMEOUT_S = 4.0
_FETCH_CHUNK_BYTES = 524_288  # 512 KiB chunks over Zenoh RPC


class _RemotePreviewCache:
    """Thread-safe latest preview frame cache with Condition wakeup for MJPEG streaming."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._frame: CapturedFrame | None = None
        self._seq: int = -1

    def update(self, frame: CapturedFrame) -> None:
        with self._cond:
            self._frame = frame
            self._seq = frame.seq
            self._cond.notify_all()

    def get_latest(self) -> CapturedFrame | None:
        with self._lock:
            return self._frame

    def wait_for_next(self, last_seq: int, timeout: float = 0.5) -> CapturedFrame | None:
        with self._cond:
            if self._seq != last_seq and self._frame is not None:
                return self._frame
            self._cond.wait(timeout=timeout)
            if self._seq != last_seq and self._frame is not None:
                return self._frame
            return None


@dataclass
class _MachineRecord:
    machine_id: str
    role: str = "camera"
    host: str = ""
    os_name: str = ""
    last_seen_mono: float = 0.0
    recording: dict[str, object] = field(default_factory=dict)
    cameras: list[dict[str, object]] = field(default_factory=list)
    ros2_topics: list[dict[str, object]] = field(default_factory=list)
    bridged_cameras: list[str] = field(default_factory=list)
    bridged_frames: int = 0
    clock: ClockHealth | None = None
    chrony: dict[str, object] | None = None
    storage: dict[str, object] | None = None


class MultiHostOrchestrator:
    """Central controller coordinating multiple DistributedAgents over Zenoh."""

    def __init__(
        self,
        config: CamBridgeConfig,
        listen: list[str] | None = None,
        local_machine_id: str | None = None,
    ) -> None:
        self.config = config
        self._listen = list(listen if listen is not None else config.transport.listen)
        if not self._listen:
            self._listen = ["tcp/0.0.0.0:7447"]
        self._local_machine_id = local_machine_id

        self.bus = ZenohBus(
            mode="router",
            listen=self._listen,
            namespace=config.transport.namespace,
        )
        self._local_agent: DistributedAgent | None = None

        self._lock = threading.Lock()
        self._machines: dict[str, _MachineRecord] = {
            m.id: _MachineRecord(machine_id=m.id, host=m.host)
            for m in config.machines
        }
        self._previews: dict[str, _RemotePreviewCache] = {}
        self._active_session_id: str | None = None
        self._active_participants: list[str] = []
        self._active_started_mono: float = 0.0
        self._active_clock_offsets_ns: dict[str, int] = {}
        self._merge_progress: dict[str, object] | None = None
        self._recent_sessions: deque[dict[str, object]] = deque(maxlen=20)

        self._stop_event = threading.Event()
        self._clock_thread: threading.Thread | None = None
        self._running = False

    @property
    def is_recording(self) -> bool:
        with self._lock:
            return self._active_session_id is not None

    def _local_connect_endpoint(self) -> str:
        """Convert a listen endpoint like tcp/0.0.0.0:7447 to tcp/127.0.0.1:7447."""
        ep = self._listen[0]
        return ep.replace("0.0.0.0", "127.0.0.1")

    def start(self) -> None:
        if self._running:
            return
        self.bus.open()
        self.bus.subscribe(self.bus.topics.all_heartbeats(), self._on_heartbeat)
        self.bus.subscribe(self.bus.topics.all_camera_previews(), self._on_preview_packet)

        if self._local_machine_id is not None:
            self._local_agent = DistributedAgent(
                config=self.config,
                machine_id=self._local_machine_id,
                connect=[self._local_connect_endpoint()],
            )
            self._local_agent.start()

        self._stop_event.clear()
        self._running = True
        self._clock_thread = threading.Thread(
            target=self._clock_probe_loop,
            name="orchestrator-clock-probe",
            daemon=True,
        )
        self._clock_thread.start()
        logger.info("MultiHostOrchestrator listening on %s", self._listen)

    def stop(self) -> None:
        self._running = False
        self._stop_event.set()
        if self.is_recording:
            try:
                self.stop_recording(auto_merge=False)
            except Exception:
                logger.exception("Error stopping active recording during shutdown")
        if self._clock_thread is not None:
            self._clock_thread.join(timeout=2.0)
            self._clock_thread = None
        if self._local_agent is not None:
            self._local_agent.stop()
            self._local_agent = None
        self.bus.close()

    def _on_heartbeat(self, _key_expr: str, payload: bytes) -> None:
        data = json.loads(payload.decode("utf-8"))
        mid = str(data["machine_id"])
        now_mono = time.monotonic()
        with self._lock:
            rec = self._machines.get(mid)
            if rec is None:
                rec = _MachineRecord(machine_id=mid)
                self._machines[mid] = rec
            rec.role = str(data.get("role", rec.role))
            rec.host = str(data.get("host", rec.host))
            rec.os_name = str(data.get("os", rec.os_name))
            rec.last_seen_mono = now_mono
            rec.recording = data.get("recording", {})
            rec.cameras = data.get("cameras", [])
            rec.ros2_topics = data.get("ros2_topics", [])
            rec.bridged_cameras = data.get("bridged_cameras", [])
            rec.bridged_frames = int(data.get("bridged_frames", 0))
            rec.chrony = data.get("chrony")
            if isinstance(data.get("storage"), dict):
                rec.storage = data["storage"]
            for cam in rec.cameras:
                cid = str(cam["camera_id"])
                if cid not in self._previews:
                    self._previews[cid] = _RemotePreviewCache()

    def _on_preview_packet(self, _key_expr: str, payload: bytes) -> None:
        frame = decode_frame_packet(payload)
        with self._lock:
            cache = self._previews.get(frame.camera_id)
            if cache is None:
                cache = _RemotePreviewCache()
                self._previews[frame.camera_id] = cache
        cache.update(frame)

    def online_machine_ids(self) -> list[str]:
        now = time.monotonic()
        with self._lock:
            return [
                mid
                for mid, rec in self._machines.items()
                if rec.last_seen_mono > 0 and (now - rec.last_seen_mono) <= _OFFLINE_TIMEOUT_S
            ]

    def _clock_probe_loop(self) -> None:
        interval = self.config.transport.clock_probe_interval_s
        while not self._stop_event.is_set():
            for mid in self.online_machine_ids():
                if self._stop_event.is_set():
                    break
                health = probe_remote_clock(
                    self.bus,
                    machine_id=mid,
                    samples=3,
                    warn_offset_ms=self.config.clock.warn_offset_ms,
                    error_offset_ms=self.config.clock.error_offset_ms,
                )
                with self._lock:
                    rec = self._machines.get(mid)
                    if rec is not None:
                        rec.clock = health
            self._stop_event.wait(timeout=interval)

    def get_latest_frame(self, camera_id: str) -> CapturedFrame | None:
        if self._local_agent is not None:
            runner = self._local_agent.local_agent.get_runner(camera_id)
            if runner is not None:
                return runner.get_latest_frame()
        with self._lock:
            cache = self._previews.get(camera_id)
        return cache.get_latest() if cache is not None else None

    def wait_for_next_frame(
        self, camera_id: str, last_seq: int, timeout: float = 0.5
    ) -> CapturedFrame | None:
        if self._local_agent is not None:
            runner = self._local_agent.local_agent.get_runner(camera_id)
            if runner is not None:
                return runner.wait_for_next_frame(last_seq, timeout=timeout)
        with self._lock:
            cache = self._previews.get(camera_id)
        if cache is None:
            time.sleep(min(0.1, timeout))
            return None
        return cache.wait_for_next(last_seq, timeout=timeout)

    def has_camera(self, camera_id: str) -> bool:
        if self._local_agent is not None and self._local_agent.local_agent.get_runner(camera_id):
            return True
        with self._lock:
            if camera_id in self._previews:
                return True
            for rec in self._machines.values():
                if any(c.get("camera_id") == camera_id for c in rec.cameras):
                    return True
        return False

    def start_recording(
        self,
        session_id: str | None = None,
        write_mcap: bool | None = None,
        write_mp4: bool | None = None,
        segment_duration_s: float | None = None,
    ) -> str:
        """Synchronized 2-phase Prepare -> Start(barrier) across all online machines."""
        with self._lock:
            if self._active_session_id is not None:
                return self._active_session_id

        participants = self.online_machine_ids()
        if not participants:
            raise RuntimeError("No online agents available to start recording.")

        sid = session_id or make_session_id(self.config.session_prefix)

        # Phase A: Prepare all online agents in parallel.
        # If one machine is already out of disk space, skip only that machine so healthy
        # machines still record.
        ready_participants: list[str] = []
        skipped_full_errors: list[str] = []
        with ThreadPoolExecutor(max_workers=len(participants)) as pool:
            prep_futures = {
                mid: pool.submit(
                    self.bus.call_rpc,
                    self.bus.topics.agent_cmd(mid),
                    {"action": "prepare", "session_id": sid},
                    5.0,
                )
                for mid in participants
            }
            for mid, fut in prep_futures.items():
                resp = fut.result()
                if resp.get("ok"):
                    ready_participants.append(mid)
                elif resp.get("storage_full"):
                    err = str(resp.get("error", f"Storage full on {mid}"))
                    logger.warning("Skipping '%s' for session '%s': %s", mid, sid, err)
                    skipped_full_errors.append(err)
                else:
                    raise RuntimeError(f"Agent '{mid}' failed prepare: {resp}")

        if not ready_participants:
            raise RuntimeError(
                "Cannot start recording — all online machines are out of disk space: "
                + "; ".join(skipped_full_errors)
            )
        participants = ready_participants

        # Snapshot current clock offsets before start
        offsets_ns: dict[str, int] = {}
        with self._lock:
            for mid in participants:
                rec = self._machines.get(mid)
                offsets_ns[mid] = rec.clock.offset_ns if (rec and rec.clock) else 0

        # Phase B: Broadcast Start with shared future wall-clock barrier
        barrier_ns = time.time_ns() + self.config.transport.start_barrier_ms * 1_000_000
        eff_seg = (
            self.config.recording.segment_duration_s
            if segment_duration_s is None
            else (None if segment_duration_s <= 0 else segment_duration_s)
        )
        start_req: dict[str, Any] = {
            "action": "start",
            "session_id": sid,
            "start_barrier_ns": barrier_ns,
            "write_mcap": write_mcap,
            "write_mp4": write_mp4,
            "segment_duration_s": eff_seg,
        }
        with ThreadPoolExecutor(max_workers=len(participants)) as pool:
            start_futures = {
                mid: pool.submit(
                    self.bus.call_rpc,
                    self.bus.topics.agent_cmd(mid),
                    start_req,
                    5.0,
                )
                for mid in participants
            }
            for mid, fut in start_futures.items():
                resp = fut.result()
                if not resp.get("ok"):
                    raise RuntimeError(f"Agent '{mid}' failed start: {resp}")

        with self._lock:
            self._active_session_id = sid
            self._active_participants = participants
            self._active_started_mono = time.monotonic()
            self._active_clock_offsets_ns = offsets_ns

        logger.info(
            "Started synchronized session '%s' across %s (barrier=+%dms)",
            sid,
            participants,
            self.config.transport.start_barrier_ms,
        )
        return sid

    def _set_merge_progress(
        self,
        phase: str,
        done: int,
        total: int,
        detail: str,
    ) -> None:
        pct = round((100.0 * done / total), 1) if total > 0 else 0.0
        with self._lock:
            self._merge_progress = {
                "active": True,
                "phase": phase,
                "done": done,
                "total": total,
                "pct": min(100.0, pct),
                "detail": detail,
            }

    def _pull_agent_mcaps(self, machine_id: str, session_id: str, dest_dir: Path) -> list[Path]:
        """Fetch all recorded MCAP segment(s) from an agent over Zenoh RPC (or reuse local)."""
        info = self.bus.call_rpc(
            self.bus.topics.agent_cmd(machine_id),
            {"action": "fetch_mcap_info", "session_id": session_id},
            timeout=10.0,
        )
        if not info.get("ok"):
            logger.warning("Agent '%s' has no MCAP for %s: %s", machine_id, session_id, info)
            return []

        files_meta = info.get("files") or [
            {
                "index": 0,
                "filename": info["filename"],
                "path": info["path"],
                "size": info["size"],
            }
        ]
        total_bytes_all = sum(int(e["size"]) for e in files_meta)
        pulled_bytes_all = 0
        results: list[Path] = []

        for seg_num, entry in enumerate(files_meta, start=1):
            file_idx = int(entry.get("index", 0))
            reported_path = Path(str(entry["path"]))
            total_size = int(entry["size"])
            if reported_path.exists() and reported_path.stat().st_size == total_size:
                pulled_bytes_all += total_size
                results.append(reported_path)
                continue

            dest_dir.mkdir(parents=True, exist_ok=True)
            local_dest = dest_dir / f"{machine_id}_{entry['filename']}"
            offset = 0
            with local_dest.open("wb") as out_f:
                while offset < total_size:
                    chunk = self.bus.call_rpc_bytes(
                        self.bus.topics.agent_cmd(machine_id),
                        {
                            "action": "fetch_mcap_chunk",
                            "session_id": session_id,
                            "file_index": file_idx,
                            "offset": offset,
                            "length": _FETCH_CHUNK_BYTES,
                        },
                        timeout=15.0,
                    )
                    if not chunk:
                        break
                    out_f.write(chunk)
                    offset += len(chunk)
                    pulled_bytes_all += len(chunk)
                    self._set_merge_progress(
                        phase="pulling",
                        done=pulled_bytes_all,
                        total=max(1, total_bytes_all),
                        detail=(
                            f"Pulling {machine_id} ({seg_num}/{len(files_meta)}): "
                            f"{pulled_bytes_all / 1e6:.1f}/{total_bytes_all / 1e6:.1f} MB"
                        ),
                    )
            logger.info(
                "Pulled %s segment %d/%d (%s, %.1f MB)",
                machine_id,
                seg_num,
                len(files_meta),
                entry["filename"],
                total_size / 1e6,
            )
            results.append(local_dest)
        return results

    def _pull_agent_mcap(self, machine_id: str, session_id: str, dest_dir: Path) -> Path | None:
        """Backwards-compatible helper returning the first MCAP pulled from an agent."""
        paths = self._pull_agent_mcaps(machine_id, session_id, dest_dir)
        return paths[0] if paths else None

    def stop_recording(self, auto_merge: bool | None = None) -> dict[str, object] | None:
        """Stop recording across all participating machines and optionally merge MCAPs."""
        with self._lock:
            sid = self._active_session_id
            participants = list(self._active_participants)
            started_mono = self._active_started_mono
            offsets_ns = dict(self._active_clock_offsets_ns)
            self._active_session_id = None
            self._active_participants = []
            self._active_clock_offsets_ns = {}

        if sid is None:
            return None

        per_machine: dict[str, dict[str, object]] = {}
        with ThreadPoolExecutor(max_workers=max(1, len(participants))) as pool:
            futures = {
                mid: pool.submit(
                    self.bus.call_rpc,
                    self.bus.topics.agent_cmd(mid),
                    {"action": "stop", "session_id": sid},
                    15.0,
                )
                for mid in participants
            }
            for mid, fut in futures.items():
                try:
                    resp = fut.result()
                    if resp.get("ok") and resp.get("summary"):
                        per_machine[mid] = resp["summary"]
                except Exception:
                    logger.exception("Error stopping agent '%s' for session '%s'", mid, sid)

        total_frames = sum(int(s.get("frames_written", 0)) for s in per_machine.values())
        total_dropped = sum(int(s.get("frames_dropped", 0)) for s in per_machine.values())
        duration_s = max(0.0, time.monotonic() - started_mono)

        should_merge = self.config.transport.auto_merge if auto_merge is None else auto_merge
        session_dir = Path(self.config.recording.output_dir) / sid
        merged_mcap_path: str | None = None
        merge_info: dict[str, object] | None = None

        if should_merge and per_machine:
            try:
                self._set_merge_progress(
                    phase="pulling",
                    done=0,
                    total=1,
                    detail="Collecting recorded MCAP segments...",
                )
                fetched_paths: list[Path] = []
                merge_offsets: dict[str, int] = {}
                chunks_dir = session_dir / "chunks"
                for mid in participants:
                    if mid not in per_machine:
                        continue
                    if not per_machine[mid].get("mcap_path") and not per_machine[mid].get(
                        "mcap_paths"
                    ):
                        continue
                    for p in self._pull_agent_mcaps(mid, sid, chunks_dir):
                        if p.exists():
                            fetched_paths.append(p)
                            if self.config.transport.apply_clock_offset_on_merge:
                                merge_offsets[str(p)] = -offsets_ns.get(mid, 0)

                if fetched_paths:
                    merged_out = session_dir / f"{sid}_merged.mcap"
                    last_logged_decile = -1

                    def _on_merge_progress(done: int, total: int) -> None:
                        nonlocal last_logged_decile
                        self._set_merge_progress(
                            phase="merging",
                            done=done,
                            total=max(1, total),
                            detail=(
                                f"Merging {len(fetched_paths)} segments: "
                                f"{done:,}/{total:,} msgs"
                            ),
                        )
                        if total > 0:
                            decile = int((done * 10) // total)
                            if decile > last_logged_decile:
                                last_logged_decile = decile
                                logger.info(
                                    "Merging %s: %d%% (%d/%d msgs)",
                                    sid,
                                    min(100, decile * 10),
                                    done,
                                    total,
                                )

                    def _on_write_progress(written: int, total: int) -> None:
                        self._set_merge_progress(
                            phase="writing",
                            done=written,
                            total=max(1, total),
                            detail=(
                                f"Writing {merged_out.name}: "
                                f"{written / 1e6:.1f}/{total / 1e6:.1f} MB"
                            ),
                        )

                    merge_info = merge_mcap_files(
                        fetched_paths,
                        merged_out,
                        time_offsets_ns=merge_offsets if merge_offsets else None,
                        compression=self.config.recording.mcap_compression,
                        on_progress=_on_merge_progress,
                        on_write_progress=_on_write_progress,
                    )
                    merged_mcap_path = str(merged_out)
            finally:
                with self._lock:
                    self._merge_progress = None

        summary: dict[str, object] = {
            "session_id": sid,
            "session_dir": str(session_dir),
            "duration_s": round(duration_s, 3),
            "frames_written": total_frames,
            "frames_dropped": total_dropped,
            "mcap_path": merged_mcap_path,
            "machines": per_machine,
            "clock_offsets_ns": offsets_ns,
            "merge": merge_info,
        }
        with self._lock:
            self._recent_sessions.appendleft(summary)
        return summary

    def get_snapshot(self) -> dict[str, object]:
        """Unified JSON telemetry snapshot compatible with the Web UI dashboard."""
        now_mono = time.monotonic()
        with self._lock:
            machines_out: list[dict[str, object]] = []
            cameras_out: list[dict[str, object]] = []
            worst_offset_ms = 0.0
            worst_clock_status = "ok"
            worst_storage_status = "ok"
            min_free_gb: float | None = None
            min_eta_s: float | None = None
            storage_alerts: list[str] = []
            total_rec_frames = 0
            total_rec_dropped = 0
            max_segments_saved = 0

            for mid, rec in sorted(self._machines.items()):
                online = (
                    rec.last_seen_mono > 0
                    and (now_mono - rec.last_seen_mono) <= _OFFLINE_TIMEOUT_S
                )
                clk = rec.clock.to_dict() if rec.clock else {
                    "offset_ms": 0.0,
                    "rtt_ms": 0.0,
                    "status": "unknown" if not online else "ok",
                }
                if online and rec.clock is not None:
                    if abs(rec.clock.offset_ms) > abs(worst_offset_ms):
                        worst_offset_ms = rec.clock.offset_ms
                    if rec.clock.status == "error":
                        worst_clock_status = "error"
                    elif rec.clock.status == "warn" and worst_clock_status != "error":
                        worst_clock_status = "warn"

                rec_dict = rec.recording if isinstance(rec.recording, dict) else {}
                rec_active = bool(rec_dict.get("active"))
                rec_storage_full = bool(rec_dict.get("storage_full"))
                rec_stop_reason = rec_dict.get("stop_reason")
                if online and (rec_active or rec_storage_full):
                    total_rec_frames += int(rec_dict.get("frames_written", 0))
                    total_rec_dropped += int(rec_dict.get("frames_dropped", 0))
                    max_segments_saved = max(
                        max_segments_saved, int(rec_dict.get("segments_saved", 0))
                    )
                if online and rec_storage_full:
                    storage_alerts.append(
                        str(rec_stop_reason or f"Storage full — stopped recording on {mid}")
                    )

                st_dict = rec.storage if isinstance(rec.storage, dict) else None
                if online and st_dict and st_dict.get("available"):
                    st_level = str(st_dict.get("status", "ok"))
                    if st_level == "critical":
                        worst_storage_status = "critical"
                    elif st_level == "warn" and worst_storage_status != "critical":
                        worst_storage_status = "warn"
                    free_val = float(st_dict.get("free_gb", 0.0))
                    if min_free_gb is None or free_val < min_free_gb:
                        min_free_gb = free_val
                    eta_val = st_dict.get("eta_seconds")
                    if eta_val is not None:
                        eta_f = float(eta_val)
                        if min_eta_s is None or eta_f < min_eta_s:
                            min_eta_s = eta_f

                machines_out.append(
                    {
                        "id": mid,
                        "role": rec.role,
                        "host": rec.host,
                        "os": rec.os_name or "-",
                        "online": online,
                        "camera_count": len(rec.cameras),
                        "clock_offset_ms": clk.get("offset_ms", 0.0),
                        "rtt_ms": clk.get("rtt_ms", 0.0),
                        "clock_status": clk.get("status", "unknown"),
                        "chrony": rec.chrony,
                        "storage": st_dict,
                        "recording_active": rec_active if online else False,
                        "storage_full": rec_storage_full if online else False,
                        "stop_reason": rec_stop_reason if online else None,
                    }
                )
                if online:
                    cameras_out.extend(rec.cameras)

            ros2_connected = False
            ros2_bridge_id: str | None = None
            ros2_topics_live: list[dict[str, object]] = [
                {
                    "topic": t,
                    "msg_type": "",
                    "publishers": 0,
                    "hz": 0.0,
                    "messages_seen": 0,
                    "active": False,
                }
                for t in self.config.ros2.topics
            ]
            ros2_bridged_cameras_set: set[str] = set()
            ros2_bridged_frames = 0
            merged_ros2_topics: dict[str, dict[str, object]] = {}
            for mid, rec in self._machines.items():
                online = (
                    rec.last_seen_mono > 0
                    and (now_mono - rec.last_seen_mono) <= _OFFLINE_TIMEOUT_S
                )
                if rec.role == "ros2" and online:
                    if not ros2_connected:
                        ros2_connected = True
                        ros2_bridge_id = mid
                    ros2_bridged_cameras_set.update(rec.bridged_cameras)
                    ros2_bridged_frames += rec.bridged_frames
                    for item in rec.ros2_topics:
                        if not isinstance(item, dict):
                            continue
                        t_name = str(item.get("topic", ""))
                        if not t_name:
                            continue
                        prev = merged_ros2_topics.get(t_name)
                        if prev is None or (
                            float(item.get("hz", 0.0)),
                            int(item.get("publishers", 0)),
                            int(item.get("messages_seen", 0)),
                        ) > (
                            float(prev.get("hz", 0.0)),
                            int(prev.get("publishers", 0)),
                            int(prev.get("messages_seen", 0)),
                        ):
                            merged_ros2_topics[t_name] = dict(item)
            if ros2_connected:
                ros2_topics_live = list(merged_ros2_topics.values())
            ros2_bridged_cameras = sorted(ros2_bridged_cameras_set)

            active = self._active_session_id is not None
            elapsed_s = (
                round(max(0.0, now_mono - self._active_started_mono), 2) if active else 0.0
            )
            return {
                "machine_id": "controller",
                "host": self._listen[0],
                "mode": self.config.recording.mode,
                "machines": machines_out,
                "storage": {
                    "available": min_free_gb is not None,
                    "free_gb": round(min_free_gb, 2) if min_free_gb is not None else 0.0,
                    "status": worst_storage_status if min_free_gb is not None else "unknown",
                    "eta_seconds": round(min_eta_s, 1) if min_eta_s is not None else None,
                    "alerts": storage_alerts,
                },
                "clock": {
                    "wall_ns": time.time_ns(),
                    "offset_ms": round(worst_offset_ms, 3),
                    "status": worst_clock_status,
                    "source": "zenoh_rtt",
                },
                "recording": {
                    "active": active,
                    "session_id": self._active_session_id,
                    "elapsed_s": elapsed_s,
                    "frames_written": total_rec_frames,
                    "frames_dropped": total_rec_dropped,
                    "segments_saved": max_segments_saved,
                    "segment_duration_s": self.config.recording.segment_duration_s,
                    "merge_progress": self._merge_progress,
                    "output_dir": self.config.recording.output_dir,
                    "write_mcap": self.config.recording.write_mcap,
                    "write_mp4": self.config.recording.write_mp4,
                },
                "ros2": {
                    "enabled": self.config.ros2.enabled or ros2_connected,
                    "connected": ros2_connected,
                    "bridge_id": ros2_bridge_id,
                    "bridged_cameras": ros2_bridged_cameras,
                    "bridged_frames": ros2_bridged_frames,
                    "topics": ros2_topics_live,
                },
                "cameras": cameras_out,
                "recent_sessions": list(self._recent_sessions),
            }

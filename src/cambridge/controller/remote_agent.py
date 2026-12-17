"""Headless host camera agent that bridges LocalAgent onto the Zenoh bus."""

from __future__ import annotations

import json
import logging
import platform
import threading
import time
from pathlib import Path
from typing import Any

from cambridge.clock import read_chrony_tracking
from cambridge.config import CamBridgeConfig
from cambridge.controller.local_agent import LocalAgent
from cambridge.protocol import CapturedFrame, encode_frame_packet
from cambridge.storage import has_sufficient_space
from cambridge.transport import ZenohBus

logger = logging.getLogger(__name__)


class DistributedAgent:
    """Runs camera capture & local recording on a host and connects to a Controller via Zenoh."""

    def __init__(
        self,
        config: CamBridgeConfig,
        machine_id: str,
        connect: list[str] | None = None,
        publish_full_stream: bool | None = None,
    ) -> None:
        self.config = config
        self.machine_id = machine_id
        self.machine = config.get_machine(machine_id)
        self._connect = list(connect if connect is not None else config.transport.connect)
        if not self._connect:
            self._connect = ["tcp/127.0.0.1:7447"]

        self._publish_full_stream = (
            publish_full_stream
            if publish_full_stream is not None
            else (
                config.transport.publish_full_stream
                or config.recording.mode == "centralized"
            )
        )
        self._preview_interval_ns = int(1_000_000_000 / max(1.0, config.ui.preview_max_fps))
        self._last_preview_ns: dict[str, int] = {}

        self.bus = ZenohBus(
            mode="client",
            connect=self._connect,
            namespace=config.transport.namespace,
        )
        self.local_agent = LocalAgent(
            config=config,
            machine_id=machine_id,
            on_frame_hook=self._on_captured_frame,
        )

        self._heartbeat_pub: Any = None
        self._preview_pubs: dict[str, Any] = {}
        self._frame_pubs: dict[str, Any] = {}
        self._pub_lock = threading.Lock()
        self._session_mcaps: dict[str, list[Path]] = {}

        self._chrony_cache: dict[str, object] = {"available": False}
        self._last_chrony_check = 0.0

        self._stop_event = threading.Event()
        self._hb_thread: threading.Thread | None = None
        self._running = False

    def start(self) -> None:
        if self._running:
            return
        self.bus.open()
        self._heartbeat_pub = self.bus.declare_publisher(
            self.bus.topics.heartbeat(self.machine_id),
            drop_on_congestion=True,
        )
        for cam_id in self.local_agent.camera_ids:
            self._preview_pubs[cam_id] = self.bus.declare_publisher(
                self.bus.topics.camera_preview(self.machine_id, cam_id),
                drop_on_congestion=True,
            )
            if self._publish_full_stream:
                self._frame_pubs[cam_id] = self.bus.declare_publisher(
                    self.bus.topics.camera_frame(self.machine_id, cam_id),
                    drop_on_congestion=True,
                )

        self.bus.register_rpc(self.bus.topics.agent_cmd(self.machine_id), self._handle_rpc)

        self.local_agent.start()
        self._stop_event.clear()
        self._running = True
        self._hb_thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"agent-hb-{self.machine_id}",
            daemon=True,
        )
        self._hb_thread.start()
        logger.info(
            "DistributedAgent '%s' started (connect=%s, cameras=%s, full_stream=%s)",
            self.machine_id,
            self._connect,
            self.local_agent.camera_ids,
            self._publish_full_stream,
        )

    def stop(self) -> None:
        self._running = False
        self._stop_event.set()
        if self._hb_thread is not None:
            self._hb_thread.join(timeout=2.0)
            self._hb_thread = None
        self.local_agent.stop()
        self.bus.close()
        self._preview_pubs.clear()
        self._frame_pubs.clear()
        self._heartbeat_pub = None

    def _refresh_chrony(self) -> dict[str, object]:
        now = time.monotonic()
        if now - self._last_chrony_check >= 10.0:
            self._last_chrony_check = now
            self._chrony_cache = read_chrony_tracking().to_dict()
        return self._chrony_cache

    def _on_captured_frame(self, frame: CapturedFrame) -> None:
        if not self._running:
            return
        pkt: bytes | None = None

        if self._publish_full_stream:
            frame_pub = self._frame_pubs.get(frame.camera_id)
            if frame_pub is not None:
                pkt = encode_frame_packet(frame)
                try:
                    frame_pub.put(pkt)
                except Exception:
                    logger.debug("Failed to publish full frame for %s", frame.camera_id)

        preview_pub = self._preview_pubs.get(frame.camera_id)
        if preview_pub is not None and frame.codec == "jpeg":
            last_ns = self._last_preview_ns.get(frame.camera_id, 0)
            if frame.mono_ns - last_ns >= self._preview_interval_ns:
                self._last_preview_ns[frame.camera_id] = frame.mono_ns
                if pkt is None:
                    pkt = encode_frame_packet(frame)
                try:
                    preview_pub.put(pkt)
                except Exception:
                    logger.debug("Failed to publish preview frame for %s", frame.camera_id)

    def _heartbeat_loop(self) -> None:
        interval = self.config.transport.heartbeat_interval_s
        while not self._stop_event.is_set():
            try:
                snap = self.local_agent.get_snapshot()
                payload = {
                    "machine_id": self.machine_id,
                    "host": self.machine.host,
                    "os": platform.system(),
                    "wall_ns": time.time_ns(),
                    "recording": snap["recording"],
                    "cameras": snap["cameras"],
                    "chrony": self._refresh_chrony(),
                    "storage": snap["storage"],
                }
                if self._heartbeat_pub is not None:
                    self._heartbeat_pub.put(json.dumps(payload).encode("utf-8"))
            except Exception:
                logger.exception("Heartbeat publish error on agent %s", self.machine_id)
            self._stop_event.wait(timeout=interval)

    def _handle_rpc(self, req: dict[str, Any]) -> dict[str, Any] | bytes:
        t2_ns = time.time_ns()
        action = req.get("action")

        if action == "clock_ping":
            t3_ns = time.time_ns()
            return {
                "ok": True,
                "machine_id": self.machine_id,
                "t1_ns": req.get("t1_ns", 0),
                "t2_ns": t2_ns,
                "t3_ns": t3_ns,
                "chrony": self._chrony_cache,
            }

        if action == "prepare":
            storage_dir = Path(self.machine.storage_dir or self.config.recording.output_dir)
            ok_space, st = has_sufficient_space(
                storage_dir,
                min_free_gb=self.config.recording.min_free_gb,
                warn_free_gb=self.config.recording.warn_free_gb,
            )
            if not ok_space:
                return {
                    "ok": False,
                    "storage_full": True,
                    "machine_id": self.machine_id,
                    "error": (
                        f"Insufficient disk space on {self.machine_id} "
                        f"({st.free_gb:.2f} GB free <= {self.config.recording.min_free_gb:.1f} GB)"
                    ),
                }
            storage_dir.mkdir(parents=True, exist_ok=True)
            return {
                "ok": True,
                "machine_id": self.machine_id,
                "camera_ids": self.local_agent.camera_ids,
                "storage_dir": str(storage_dir),
            }

        if action == "start":
            sid = self.local_agent.start_recording(
                session_id=req.get("session_id"),
                write_mcap=req.get("write_mcap"),
                write_mp4=req.get("write_mp4"),
                start_barrier_ns=req.get("start_barrier_ns"),
                segment_duration_s=req.get("segment_duration_s"),
            )
            return {"ok": True, "machine_id": self.machine_id, "session_id": sid}

        if action == "stop":
            summary = self.local_agent.stop_recording()
            if summary is None:
                return {"ok": True, "machine_id": self.machine_id, "summary": None}
            paths = [Path(p) for p in summary.mcap_paths]
            if not paths and summary.mcap_path:
                paths = [Path(summary.mcap_path)]
            if paths:
                self._session_mcaps[summary.session_id] = paths
            return {
                "ok": True,
                "machine_id": self.machine_id,
                "summary": summary.to_dict(),
            }

        if action == "fetch_mcap_info":
            sid = str(req.get("session_id", ""))
            mcap_paths = [p for p in self._session_mcaps.get(sid, []) if p.exists()]
            if not mcap_paths:
                return {"ok": False, "error": f"No MCAP file recorded for session '{sid}'"}
            files_meta = [
                {
                    "index": idx,
                    "filename": p.name,
                    "path": str(p),
                    "size": p.stat().st_size,
                }
                for idx, p in enumerate(mcap_paths)
            ]
            first = files_meta[0]
            return {
                "ok": True,
                "machine_id": self.machine_id,
                "session_id": sid,
                "filename": first["filename"],
                "path": first["path"],
                "size": first["size"],
                "files": files_meta,
            }

        if action == "fetch_mcap_chunk":
            sid = str(req.get("session_id", ""))
            file_index = int(req.get("file_index", 0))
            offset = int(req.get("offset", 0))
            length = min(int(req.get("length", 524_288)), 4 * 1024 * 1024)
            mcap_paths = self._session_mcaps.get(sid, [])
            if file_index < 0 or file_index >= len(mcap_paths):
                return b""
            mcap_path = mcap_paths[file_index]
            if not mcap_path.exists():
                return b""
            with mcap_path.open("rb") as f:
                f.seek(offset)
                return f.read(length)

        return {"ok": False, "error": f"Unknown RPC action: {action!r}"}

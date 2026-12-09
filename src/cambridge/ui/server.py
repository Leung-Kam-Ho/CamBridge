"""FastAPI server providing REST controls, WebSocket telemetry, and MJPEG previews.

Works seamlessly with both LocalAgent (single-machine standalone) and
MultiHostOrchestrator (multi-PC distributed Zenoh mode).
"""

from __future__ import annotations

import asyncio
import struct
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, Response, StreamingResponse
from pydantic import BaseModel

from cambridge.capture import discover_all_devices
from cambridge.config import CamBridgeConfig
from cambridge.controller.local_agent import LocalAgent
from cambridge.controller.orchestrator import MultiHostOrchestrator
from cambridge.protocol import CapturedFrame

_STATIC_DIR = Path(__file__).parent / "static"


class StartRecordingRequest(BaseModel):
    session_id: str | None = None
    write_mcap: bool | None = None
    write_mp4: bool | None = None
    segment_duration_s: float | None = None


def create_app(
    config: CamBridgeConfig,
    machine_id: str | None = None,
    agent: LocalAgent | None = None,
    orchestrator: MultiHostOrchestrator | None = None,
) -> FastAPI:
    """Build the FastAPI application bound to a LocalAgent or MultiHostOrchestrator."""
    if agent is not None and orchestrator is not None:
        raise ValueError("Pass either 'agent' or 'orchestrator', not both.")

    owned_controller = agent is None and orchestrator is None
    controller: Any = orchestrator or agent or LocalAgent(config=config, machine_id=machine_id)
    is_orchestrator = isinstance(controller, MultiHostOrchestrator)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if owned_controller:
            controller.start()
        try:
            yield
        finally:
            if owned_controller:
                controller.stop()

    app = FastAPI(title="CamBridge", version="0.1.0", lifespan=lifespan)
    app.state.controller = controller
    app.state.config = config

    def _has_camera(camera_id: str) -> bool:
        if is_orchestrator:
            return bool(controller.has_camera(camera_id))
        return controller.get_runner(camera_id) is not None

    def _get_latest_frame(camera_id: str) -> CapturedFrame | None:
        if is_orchestrator:
            return controller.get_latest_frame(camera_id)
        runner = controller.get_runner(camera_id)
        return runner.get_latest_frame() if runner is not None else None

    def _wait_next_frame(camera_id: str, last_seq: int, timeout: float) -> CapturedFrame | None:
        if is_orchestrator:
            return controller.wait_for_next_frame(camera_id, last_seq, timeout=timeout)
        runner = controller.get_runner(camera_id)
        if runner is None:
            return None
        return runner.wait_for_next_frame(last_seq, timeout=timeout)

    def _camera_still_active(camera_id: str) -> bool:
        if is_orchestrator:
            return bool(controller.has_camera(camera_id))
        runner = controller.get_runner(camera_id)
        if runner is None:
            return False
        return runner.get_stats().status in ("starting", "streaming", "recording")

    def _list_camera_ids(self_unused: None = None) -> list[str]:
        if is_orchestrator:
            return [str(c["camera_id"]) for c in controller.get_snapshot().get("cameras", [])]
        return list(controller.camera_ids)

    @app.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse:
        html_path = _STATIC_DIR / "index.html"
        return HTMLResponse(html_path.read_text(encoding="utf-8"))

    @app.get("/api/status")
    async def get_status() -> dict[str, object]:
        return controller.get_snapshot()

    @app.get("/api/devices")
    async def get_devices(include_mock: bool = False) -> dict[str, object]:
        devices = discover_all_devices(include_mock=include_mock)
        return {"devices": [d.to_dict() for d in devices]}

    @app.post("/api/recording/start")
    async def start_recording(req: StartRecordingRequest | None = None) -> dict[str, object]:
        body = req or StartRecordingRequest()
        try:
            sid = await asyncio.to_thread(
                controller.start_recording,
                session_id=body.session_id,
                write_mcap=body.write_mcap,
                write_mp4=body.write_mp4,
                segment_duration_s=body.segment_duration_s,
            )
        except RuntimeError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"status": "recording", "session_id": sid}

    @app.post("/api/recording/stop")
    async def stop_recording() -> dict[str, object]:
        summary = await asyncio.to_thread(controller.stop_recording)
        if summary is None:
            return {"status": "idle", "summary": None}
        payload = summary.to_dict() if hasattr(summary, "to_dict") else summary
        return {"status": "stopped", "summary": payload}

    @app.get("/api/cameras/{camera_id}/snapshot.jpg")
    async def camera_snapshot(camera_id: str) -> Response:
        if not _has_camera(camera_id):
            raise HTTPException(status_code=404, detail=f"Unknown camera: {camera_id}")
        frame = _get_latest_frame(camera_id)
        if frame is None:
            raise HTTPException(status_code=503, detail="No frame available yet")
        return Response(content=frame.data, media_type="image/jpeg")

    @app.get("/api/cameras/{camera_id}/mjpeg")
    async def camera_mjpeg(camera_id: str) -> StreamingResponse:
        if not _has_camera(camera_id):
            raise HTTPException(status_code=404, detail=f"Unknown camera: {camera_id}")

        min_interval = 1.0 / max(1.0, config.ui.preview_max_fps)

        async def frame_generator() -> AsyncIterator[bytes]:
            last_seq = -1
            last_sent = 0.0
            while True:
                frame = await asyncio.to_thread(_wait_next_frame, camera_id, last_seq, 0.5)
                if frame is None:
                    if not _camera_still_active(camera_id):
                        break
                    continue
                now = time.monotonic()
                if now - last_sent < min_interval:
                    last_seq = frame.seq
                    continue
                last_seq = frame.seq
                last_sent = now
                if frame.codec != "jpeg":
                    continue
                header = (
                    b"--frame\r\n"
                    b"Content-Type: image/jpeg\r\n"
                    + f"Content-Length: {len(frame.data)}\r\n\r\n".encode("ascii")
                )
                yield header + frame.data + b"\r\n"

        return StreamingResponse(
            frame_generator(),
            media_type="multipart/x-mixed-replace; boundary=frame",
        )

    @app.websocket("/ws/telemetry")
    async def telemetry_ws(ws: WebSocket) -> None:
        await ws.accept()
        try:
            while True:
                await ws.send_json(controller.get_snapshot())
                await asyncio.sleep(0.25)
        except WebSocketDisconnect:
            return

    @app.websocket("/ws/previews")
    async def previews_ws(ws: WebSocket) -> None:
        """Multiplex live JPEG previews for all local and remote cameras over one WebSocket.

        Avoids the browser HTTP/1.1 6-connection-per-origin limit when viewing 6+ cameras.
        Binary packet layout: uint16 big-endian cam_id_len | utf-8 cam_id | raw JPEG bytes.
        """
        await ws.accept()
        interval = 1.0 / max(1.0, config.ui.preview_max_fps)
        last_seqs: dict[str, int] = {}
        try:
            while True:
                t0 = time.monotonic()
                for cam_id in _list_camera_ids():
                    frame = _get_latest_frame(cam_id)
                    if frame is None or frame.codec != "jpeg":
                        continue
                    if last_seqs.get(cam_id) == frame.seq:
                        continue
                    last_seqs[cam_id] = frame.seq
                    cid_b = cam_id.encode("utf-8")
                    packet = struct.pack("!H", len(cid_b)) + cid_b + frame.data
                    await ws.send_bytes(packet)
                sleep_s = interval - (time.monotonic() - t0)
                if sleep_s > 0.005:
                    await asyncio.sleep(sleep_s)
                else:
                    await asyncio.sleep(0.005)
        except WebSocketDisconnect:
            return

    return app

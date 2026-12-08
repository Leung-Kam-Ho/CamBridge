"""FastAPI server providing REST controls, WebSocket telemetry, and MJPEG previews."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, Response, StreamingResponse
from pydantic import BaseModel

from cambridge.capture import discover_all_devices
from cambridge.config import CamBridgeConfig
from cambridge.controller.local_agent import LocalAgent

_STATIC_DIR = Path(__file__).parent / "static"


class StartRecordingRequest(BaseModel):
    session_id: str | None = None
    write_mcap: bool | None = None
    write_mp4: bool | None = None


def create_app(
    config: CamBridgeConfig,
    machine_id: str | None = None,
    agent: LocalAgent | None = None,
) -> FastAPI:
    """Build the FastAPI application bound to a LocalAgent instance."""
    owned_agent = agent is None
    local_agent = agent or LocalAgent(config=config, machine_id=machine_id)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if owned_agent:
            local_agent.start()
        try:
            yield
        finally:
            if owned_agent:
                local_agent.stop()

    app = FastAPI(title="CamBridge", version="0.1.0", lifespan=lifespan)
    app.state.agent = local_agent
    app.state.config = config

    @app.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse:
        html_path = _STATIC_DIR / "index.html"
        return HTMLResponse(html_path.read_text(encoding="utf-8"))

    @app.get("/api/status")
    async def get_status() -> dict[str, object]:
        return local_agent.get_snapshot()

    @app.get("/api/devices")
    async def get_devices(include_mock: bool = False) -> dict[str, object]:
        devices = discover_all_devices(include_mock=include_mock)
        return {"devices": [d.to_dict() for d in devices]}

    @app.post("/api/recording/start")
    async def start_recording(req: StartRecordingRequest | None = None) -> dict[str, object]:
        body = req or StartRecordingRequest()
        sid = local_agent.start_recording(
            session_id=body.session_id,
            write_mcap=body.write_mcap,
            write_mp4=body.write_mp4,
        )
        return {"status": "recording", "session_id": sid}

    @app.post("/api/recording/stop")
    async def stop_recording() -> dict[str, object]:
        summary = local_agent.stop_recording()
        if summary is None:
            return {"status": "idle", "summary": None}
        return {"status": "stopped", "summary": summary.to_dict()}

    @app.get("/api/cameras/{camera_id}/snapshot.jpg")
    async def camera_snapshot(camera_id: str) -> Response:
        runner = local_agent.get_runner(camera_id)
        if runner is None:
            raise HTTPException(status_code=404, detail=f"Unknown camera: {camera_id}")
        frame = runner.get_latest_frame()
        if frame is None:
            raise HTTPException(status_code=503, detail="No frame available yet")
        return Response(content=frame.data, media_type="image/jpeg")

    @app.get("/api/cameras/{camera_id}/mjpeg")
    async def camera_mjpeg(camera_id: str) -> StreamingResponse:
        runner = local_agent.get_runner(camera_id)
        if runner is None:
            raise HTTPException(status_code=404, detail=f"Unknown camera: {camera_id}")

        min_interval = 1.0 / max(1.0, config.ui.preview_max_fps)

        async def frame_generator() -> AsyncIterator[bytes]:
            last_seq = -1
            last_sent = 0.0
            while True:
                frame = await asyncio.to_thread(runner.wait_for_next_frame, last_seq, 0.5)
                if frame is None:
                    if not runner.get_stats().status in ("starting", "streaming", "recording"):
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
                await ws.send_json(local_agent.get_snapshot())
                await asyncio.sleep(0.25)
        except WebSocketDisconnect:
            return

    return app

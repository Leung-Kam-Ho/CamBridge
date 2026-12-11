"""Integration tests for the FastAPI Web UI and live camera endpoints."""

from __future__ import annotations

import time
from pathlib import Path

from fastapi.testclient import TestClient

from cambridge.config import RecordingConfig, default_mock_config
from cambridge.ui import create_app


def test_web_ui_endpoints_and_recording_lifecycle(tmp_path: Path) -> None:
    cfg = default_mock_config(num_cameras=2)
    cfg.recording = RecordingConfig(
        mode="standalone",
        output_dir=str(tmp_path),
        write_mcap=True,
        write_mp4=False,
    )
    cfg.machines[0].storage_dir = str(tmp_path)
    app = create_app(cfg)

    with TestClient(app) as client:
        # Index page loads with fullscreen preview overlay
        resp = client.get("/")
        assert resp.status_code == 200
        assert "CamBridge" in resp.text
        assert 'id="fs-overlay"' in resp.text
        assert "openFullscreen(" in resp.text

        # Wait briefly for mock frames to flow
        time.sleep(0.25)

        status = client.get("/api/status").json()
        assert len(status["cameras"]) == 2
        assert status["recording"]["active"] is False
        assert status["cameras"][0]["frames_captured"] > 0

        # Snapshot returns valid JPEG
        snap = client.get("/api/cameras/cam_0/snapshot.jpg")
        assert snap.status_code == 200
        assert snap.headers["content-type"] == "image/jpeg"
        assert snap.content[:2] == b"\xff\xd8"

        # Multiplexed WebSocket preview stream delivers all cameras over one socket
        seen_ws_cams: set[str] = set()
        with client.websocket_connect("/ws/previews") as ws:
            for _ in range(10):
                pkt = ws.receive_bytes()
                id_len = int.from_bytes(pkt[:2], "big")
                cid = pkt[2 : 2 + id_len].decode("utf-8")
                jpeg = pkt[2 + id_len :]
                assert jpeg[:2] == b"\xff\xd8"
                seen_ws_cams.add(cid)
                if seen_ws_cams == {"cam_0", "cam_1"}:
                    break
        assert seen_ws_cams == {"cam_0", "cam_1"}

        # Start and stop recording through HTTP API
        start_resp = client.post("/api/recording/start", json={"session_id": "ui_test_session"})
        assert start_resp.status_code == 200
        assert start_resp.json()["session_id"] == "ui_test_session"

        time.sleep(0.4)

        stop_resp = client.post("/api/recording/stop")
        assert stop_resp.status_code == 200
        payload = stop_resp.json()
        summary = payload["summary"]
        assert summary["frames_written"] >= 10
        assert Path(summary["mcap_path"]).exists()

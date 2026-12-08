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
    app = create_app(config=cfg)

    with TestClient(app) as client:
        # Index page loads
        resp = client.get("/")
        assert resp.status_code == 200
        assert "CamBridge" in resp.text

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

        # Start and stop recording through HTTP API
        start_resp = client.post("/api/recording/start", json={"session_id": "ui_test_session"})
        assert start_resp.status_code == 200
        assert start_resp.json()["session_id"] == "ui_test_session"

        time.sleep(0.4)

        stop_resp = client.post("/api/recording/stop")
        assert stop_resp.status_code == 200
        payload = stop_resp.json()
        assert payload["status"] == "stopped"
        summary = payload["summary"]
        assert summary["frames_written"] >= 10
        assert Path(summary["mcap_path"]).exists()

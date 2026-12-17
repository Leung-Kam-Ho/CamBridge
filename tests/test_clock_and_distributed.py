"""Unit and integration tests for Clock Monitor, Zenoh Transport, and 2-PC 6-camera sync."""

from __future__ import annotations

import socket
import time
from pathlib import Path

from fastapi.testclient import TestClient
from mcap.reader import make_reader

from cambridge.clock import (
    classify_clock_status,
    compute_ntp_offset,
    parse_chrony_tracking,
)
from cambridge.config import (
    CamBridgeConfig,
    CameraConfig,
    MachineConfig,
    RecordingConfig,
    TransportConfig,
)
from cambridge.controller import DistributedAgent, MultiHostOrchestrator
from cambridge.recorder import decode_compressed_image_cdr
from cambridge.ui import create_app


def _free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _make_two_pc_config(tmp_path: Path, port: int) -> CamBridgeConfig:
    endpoint = f"tcp/127.0.0.1:{port}"
    return CamBridgeConfig(
        session_prefix="test_2pc",
        recording=RecordingConfig(
            mode="distributed",
            output_dir=str(tmp_path / "ctl_out"),
            write_mcap=True,
            write_mp4=False,
        ),
        transport=TransportConfig(
            namespace=f"cb_test_{port}",
            listen=[endpoint],
            connect=[endpoint],
            publish_full_stream=False,
            start_barrier_ms=120,
            auto_merge=True,
            heartbeat_interval_s=0.15,
            clock_probe_interval_s=0.3,
        ),
        machines=[
            MachineConfig(
                id="pc1",
                host="127.0.0.1",
                storage_dir=str(tmp_path / "pc1_store"),
                cameras=[
                    CameraConfig(
                        id=f"pc1_cam_{i}",
                        backend="mock",
                        device_id=f"mock://{i}",
                        width=320,
                        height=240,
                        fps=25.0,
                    )
                    for i in range(3)
                ],
            ),
            MachineConfig(
                id="pc2",
                host="127.0.0.1",
                storage_dir=str(tmp_path / "pc2_store"),
                cameras=[
                    CameraConfig(
                        id=f"pc2_cam_{i}",
                        backend="mock",
                        device_id=f"mock://{i + 3}",
                        width=320,
                        height=240,
                        fps=25.0,
                    )
                    for i in range(3)
                ],
            ),
        ],
    )


def test_ntp_offset_math_and_classification() -> None:
    # Remote clock is +5 ms ahead of local clock, 1 ms one-way latency, 0.2 ms handler time
    t1 = 1_000_000_000
    t2 = 1_006_000_000  # t1 + 1ms net + 5ms skew
    t3 = 1_006_200_000  # +0.2ms handler
    t4 = 1_002_200_000  # t1 + 2ms net + 0.2ms handler
    offset_ns, rtt_ns = compute_ntp_offset(t1, t2, t3, t4)
    assert offset_ns == 5_000_000
    assert rtt_ns == 2_000_000

    assert classify_clock_status(0.5, 2.0, 10.0) == "ok"
    assert classify_clock_status(-3.5, 2.0, 10.0) == "warn"
    assert classify_clock_status(12.0, 2.0, 10.0) == "error"


def test_parse_chrony_tracking() -> None:
    sample = """
Reference ID    : C0A8010A (pc1.lan)
Stratum         : 2
Ref time (UTC)  : Tue Dec 08 10:15:00 2026
System time     : 0.000421000 seconds slow of NTP time
Last offset     : -0.000150000 seconds
"""
    info = parse_chrony_tracking(sample)
    assert info.available is True
    assert info.stratum == 2
    assert info.reference_id == "C0A8010A (pc1.lan)"
    assert info.system_time_ms is not None and abs(info.system_time_ms - (-0.421)) < 1e-6
    assert info.last_offset_ms is not None and abs(info.last_offset_ms - (-0.15)) < 1e-6


def test_two_pc_six_camera_distributed_recording_and_auto_merge(tmp_path: Path) -> None:
    port = _free_tcp_port()
    cfg = _make_two_pc_config(tmp_path, port)
    endpoint = f"tcp/127.0.0.1:{port}"

    orchestrator = MultiHostOrchestrator(config=cfg, listen=[endpoint])
    agent1 = DistributedAgent(config=cfg, machine_id="pc1", connect=[endpoint])
    agent2 = DistributedAgent(config=cfg, machine_id="pc2", connect=[endpoint])

    orchestrator.start()
    agent1.start()
    agent2.start()
    try:
        # Wait for both agents to register via heartbeat + clock probe + previews
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline:
            online = set(orchestrator.online_machine_ids())
            snap = orchestrator.get_snapshot()
            clock_ready = all(
                m["clock_status"] == "ok" for m in snap["machines"] if m["online"]
            )
            previews_ready = all(
                orchestrator.get_latest_frame(cid) is not None
                for cid in ("pc1_cam_0", "pc2_cam_0")
            )
            if online == {"pc1", "pc2"} and clock_ready and previews_ready:
                break
            time.sleep(0.1)

        assert set(orchestrator.online_machine_ids()) == {"pc1", "pc2"}
        snap = orchestrator.get_snapshot()
        assert len(snap["cameras"]) == 6
        assert abs(float(snap["clock"]["offset_ms"])) < 10.0

        # Synchronized recording across all 6 cameras on both agents
        sid = orchestrator.start_recording(session_id="sync_6cam")
        assert sid == "sync_6cam"
        time.sleep(0.65)
        summary = orchestrator.stop_recording(auto_merge=True)

        assert summary is not None
        assert summary["frames_dropped"] == 0
        assert int(summary["frames_written"]) >= 30
        merged_path = Path(str(summary["mcap_path"]))
        assert merged_path.exists()

        # Verify remote Zenoh chunk-pull explicitly by fetching into a separate folder
        fetched = orchestrator._pull_agent_mcap("pc2", "sync_6cam", tmp_path / "verify_pull")
        assert fetched is not None and fetched.exists() and fetched.stat().st_size > 0

        # Inspect merged 6-camera ROS 2 MCAP
        with merged_path.open("rb") as f:
            reader = make_reader(f)
            assert reader.get_header().profile == "ros2"
            topics: set[str] = set()
            timestamps: list[int] = []
            for _schema, channel, msg in reader.iter_messages():
                topics.add(channel.topic)
                timestamps.append(msg.log_time)
                decoded = decode_compressed_image_cdr(msg.data)
                assert decoded.stamp_ns == msg.log_time
                assert decoded.data[:2] == b"\xff\xd8"

        assert len(topics) == 6
        assert topics == {
            "/cam/pc1_cam_0/compressed",
            "/cam/pc1_cam_1/compressed",
            "/cam/pc1_cam_2/compressed",
            "/cam/pc2_cam_0/compressed",
            "/cam/pc2_cam_1/compressed",
            "/cam/pc2_cam_2/compressed",
        }
        assert timestamps == sorted(timestamps)
        assert len(timestamps) == int(summary["frames_written"])
    finally:
        agent2.stop()
        agent1.stop()
        orchestrator.stop()


def test_distributed_web_ui_with_orchestrator(tmp_path: Path) -> None:
    port = _free_tcp_port()
    cfg = _make_two_pc_config(tmp_path, port)
    endpoint = f"tcp/127.0.0.1:{port}"

    orchestrator = MultiHostOrchestrator(
        config=cfg,
        listen=[endpoint],
        local_machine_id="pc1",
    )
    remote_agent = DistributedAgent(config=cfg, machine_id="pc2", connect=[endpoint])
    app = create_app(cfg, orchestrator=orchestrator)

    orchestrator.start()
    remote_agent.start()
    try:
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline:
            if (
                set(orchestrator.online_machine_ids()) == {"pc1", "pc2"}
                and orchestrator.get_latest_frame("pc2_cam_2") is not None
            ):
                break
            time.sleep(0.1)

        with TestClient(app) as client:
            status = client.get("/api/status").json()
            assert len(status["machines"]) == 2
            assert all(m["online"] for m in status["machines"])
            assert len(status["cameras"]) == 6

            # Remote camera snapshot works via Zenoh preview cache
            snap_resp = client.get("/api/cameras/pc2_cam_2/snapshot.jpg")
            assert snap_resp.status_code == 200
            assert snap_resp.content[:2] == b"\xff\xd8"

            # Trigger synchronized recording from REST API
            start_r = client.post(
                "/api/recording/start",
                json={"session_id": "ui_2pc", "segment_duration_s": 0.25},
            )
            assert start_r.status_code == 200
            time.sleep(0.65)
            stop_r = client.post("/api/recording/stop")
            assert stop_r.status_code == 200
            summary = stop_r.json()["summary"]
            merged_path = summary["mcap_path"]
            assert merged_path and Path(merged_path).exists()
            # Verify each machine rolled >= 2 segments and merged seamlessly into all 6 topics
            assert len(summary["machines"]["pc1"]["mcap_paths"]) >= 2
            assert len(summary["machines"]["pc2"]["mcap_paths"]) >= 2
            with Path(merged_path).open("rb") as f:
                r = make_reader(f)
                assert r.get_summary().statistics.message_count == summary["frames_written"]
    finally:
        remote_agent.stop()
        orchestrator.stop()


def test_prefer_ipv4_endpoint_handles_mdns_ipv6_first(monkeypatch) -> None:
    from cambridge.transport.zenoh_bus import _prefer_ipv4_endpoint

    def fake_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
        if host == "macbook.local":
            return [
                (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("fe80::1", port, 0, 26)),
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.168.1.42", port)),
            ]
        if host == "ipv4first.local":
            return [
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.168.1.50", port)),
                (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("fe80::2", port, 0, 26)),
            ]
        if host == "ipv6only.local":
            return [
                (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("fe80::3", port, 0, 26)),
            ]
        raise socket.gaierror("not found")

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)

    assert _prefer_ipv4_endpoint("tcp/macbook.local:7447") == "tcp/192.168.1.42:7447"
    assert (
        _prefer_ipv4_endpoint("tcp/macbook.local:7447#iface=en0")
        == "tcp/192.168.1.42:7447#iface=en0"
    )
    assert _prefer_ipv4_endpoint("tcp/ipv4first.local:7447") == "tcp/ipv4first.local:7447"
    assert _prefer_ipv4_endpoint("tcp/ipv6only.local:7447") == "tcp/ipv6only.local:7447"
    assert _prefer_ipv4_endpoint("tcp/192.168.1.42:7447") == "tcp/192.168.1.42:7447"
    assert _prefer_ipv4_endpoint("tcp/[::1]:7447") == "tcp/[::1]:7447"
    assert _prefer_ipv4_endpoint("tls/macbook.local:7447") == "tls/macbook.local:7447"
    assert _prefer_ipv4_endpoint("tcp/missing.local:7447") == "tcp/missing.local:7447"


def test_storage_status_classification_and_eta(tmp_path: Path, monkeypatch) -> None:
    import shutil
    from collections import namedtuple

    from cambridge.storage import read_storage_status

    Usage = namedtuple("Usage", ["total", "used", "free"])
    gib = 1024**3

    monkeypatch.setattr(shutil, "disk_usage", lambda _p: Usage(100 * gib, 50 * gib, 50 * gib))
    st_ok = read_storage_status(
        tmp_path / "nonexistent_subdir",
        min_free_gb=2.0,
        warn_free_gb=20.0,
        write_bytes_per_s=10 * 1024 * 1024,
    )
    assert st_ok.available is True
    assert st_ok.status == "ok"
    assert st_ok.free_gb == 50.0
    assert st_ok.eta_seconds is not None and st_ok.eta_seconds > 4000

    monkeypatch.setattr(shutil, "disk_usage", lambda _p: Usage(100 * gib, 90 * gib, 10 * gib))
    st_warn = read_storage_status(tmp_path, min_free_gb=2.0, warn_free_gb=20.0)
    assert st_warn.status == "warn"

    monkeypatch.setattr(shutil, "disk_usage", lambda _p: Usage(100 * gib, 99 * gib, 1 * gib))
    st_crit = read_storage_status(tmp_path, min_free_gb=2.0, warn_free_gb=20.0)
    assert st_crit.status == "critical"


def test_low_disk_auto_stops_only_full_machine_not_both(tmp_path: Path, monkeypatch) -> None:
    """When pc2 runs out of storage mid-recording, only pc2 cleanly stops; pc1 keeps recording."""
    import shutil
    from collections import namedtuple

    Usage = namedtuple("Usage", ["total", "used", "free"])
    gib = 1024**3
    pc2_dir = (tmp_path / "pc2_store").resolve()
    pc2_full = {"flag": False}

    def fake_disk_usage(path: Path):
        resolved = Path(path).resolve()
        if str(resolved).startswith(str(pc2_dir)) and pc2_full["flag"]:
            return Usage(100 * gib, 99 * gib, 1 * gib)
        return Usage(100 * gib, 20 * gib, 80 * gib)

    monkeypatch.setattr(shutil, "disk_usage", fake_disk_usage)

    port = _free_tcp_port()
    cfg = _make_two_pc_config(tmp_path, port)
    cfg.recording.min_free_gb = 2.0
    cfg.recording.warn_free_gb = 20.0
    endpoint = f"tcp/127.0.0.1:{port}"

    orchestrator = MultiHostOrchestrator(
        config=cfg,
        listen=[endpoint],
        local_machine_id="pc1",
    )
    remote_agent = DistributedAgent(config=cfg, machine_id="pc2", connect=[endpoint])
    orchestrator.start()
    remote_agent.start()
    try:
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline:
            if set(orchestrator.online_machine_ids()) == {"pc1", "pc2"}:
                break
            time.sleep(0.1)
        assert set(orchestrator.online_machine_ids()) == {"pc1", "pc2"}

        # Start recording on both machines
        orchestrator.start_recording(session_id="disk_guard_test")
        # Speed up storage check interval on both recorders for fast deterministic testing
        assert orchestrator._local_agent is not None
        assert orchestrator._local_agent.local_agent._recorder is not None
        assert remote_agent.local_agent._recorder is not None
        orchestrator._local_agent.local_agent._recorder._storage_check_interval_s = 0.05
        remote_agent.local_agent._recorder._storage_check_interval_s = 0.05

        time.sleep(0.35)
        # Simulate pc2's SSD running out of space mid-recording
        pc2_full["flag"] = True

        # Wait for pc2 to auto-stop while pc1 stays active
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if remote_agent.local_agent._recorder.storage_full:
                break
            time.sleep(0.05)

        assert remote_agent.local_agent._recorder.storage_full is True
        assert remote_agent.local_agent._recorder.is_active is False
        assert orchestrator._local_agent.local_agent._recorder.storage_full is False
        assert orchestrator._local_agent.local_agent._recorder.is_active is True

        # Let pc1 continue recording more frames after pc2 auto-stopped
        pc1_frames_before = orchestrator._local_agent.local_agent._recorder.frames_written
        pc2_frames_at_stop = remote_agent.local_agent._recorder.frames_written
        time.sleep(0.4)
        assert orchestrator._local_agent.local_agent._recorder.frames_written > pc1_frames_before
        assert remote_agent.local_agent._recorder.frames_written == pc2_frames_at_stop

        # Wait for orchestrator snapshot to reflect pc2's storage_full heartbeat
        snap = orchestrator.get_snapshot()
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            snap = orchestrator.get_snapshot()
            if snap["storage"]["status"] == "critical" and snap["storage"]["alerts"]:
                break
            time.sleep(0.05)
        assert snap["storage"]["status"] == "critical"
        assert len(snap["storage"]["alerts"]) == 1
        by_id = {m["id"]: m for m in snap["machines"]}
        assert by_id["pc2"]["storage_full"] is True
        assert by_id["pc2"]["recording_active"] is False
        assert by_id["pc1"]["storage_full"] is False
        assert by_id["pc1"]["recording_active"] is True

        # Stopping now cleanly returns both pc1's full recording and pc2's finalized pre-cutoff MCAP
        summary = orchestrator.stop_recording()
        assert summary is not None
        assert summary["machines"]["pc2"]["storage_full"] is True
        assert summary["machines"]["pc1"]["storage_full"] is False
        pc1_written = summary["machines"]["pc1"]["frames_written"]
        pc2_written = summary["machines"]["pc2"]["frames_written"]
        assert pc1_written > pc2_written
        merged = Path(str(summary["mcap_path"]))
        assert merged.exists()
        with merged.open("rb") as f:
            st = make_reader(f).get_summary().statistics
            assert st.message_count == summary["frames_written"]

        # Starting a new recording while pc2 is STILL full skips pc2 and records on pc1 only
        orchestrator.start_recording(session_id="pc1_only_when_pc2_full")
        time.sleep(0.3)
        summary2 = orchestrator.stop_recording()
        assert summary2 is not None
        assert "pc1" in summary2["machines"]
        assert "pc2" not in summary2["machines"]
        assert summary2["machines"]["pc1"]["frames_written"] > 0
    finally:
        remote_agent.stop()
        orchestrator.stop()

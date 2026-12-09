"""Integration tests for ROS 2 metadata.yaml, Zenoh->ROS 2 bridge, and unified MCAP merge."""

from __future__ import annotations

import socket
import time
from pathlib import Path

import yaml
from fastapi.testclient import TestClient
from mcap.reader import make_reader

from cambridge.config import (
    CamBridgeConfig,
    CameraConfig,
    MachineConfig,
    RecordingConfig,
    ROS2Config,
    TransportConfig,
)
from cambridge.controller import MultiHostOrchestrator
from cambridge.protocol import CapturedFrame
from cambridge.recorder import McapCameraWriter, write_ros2_bag_metadata
from cambridge.ros2 import MockROS2Runtime, ROS2BridgeAgent
from cambridge.ui import create_app


def _free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_ros2_bag_metadata_yaml_generated(tmp_path: Path) -> None:
    mcap_path = tmp_path / "sample.mcap"
    writer = McapCameraWriter(mcap_path)
    base_ns = 1_735_000_000_000_000_000
    for i in range(4):
        writer.write_frame(
            CapturedFrame(
                camera_id="cam_0",
                machine_id="mac_host",
                seq=i,
                wall_ns=base_ns + i * 33_000_000,
                mono_ns=i * 33_000_000,
                hw_pts_ns=None,
                width=640,
                height=480,
                codec="jpeg",
                data=b"\xff\xd8TEST\xff\xd9",
                frame_id="cam_0_optical_frame",
                topic="/cam/cam_0/compressed",
            )
        )
    writer.close()

    meta_path = write_ros2_bag_metadata(mcap_path)
    assert meta_path.exists()
    doc = yaml.safe_load(meta_path.read_text(encoding="utf-8"))
    info = doc["rosbag2_bagfile_information"]
    assert info["storage_identifier"] == "mcap"
    assert info["message_count"] == 4
    assert info["relative_file_paths"] == ["sample.mcap"]
    assert info["topics_with_message_count"][0]["topic_metadata"]["name"] == "/cam/cam_0/compressed"
    assert (
        info["topics_with_message_count"][0]["topic_metadata"]["type"]
        == "sensor_msgs/msg/CompressedImage"
    )


def test_end_to_end_cameras_plus_ros2_bridge_and_unified_mcap_merge(tmp_path: Path) -> None:
    port = _free_tcp_port()
    endpoint = f"tcp/127.0.0.1:{port}"

    cfg = CamBridgeConfig(
        session_prefix="ros2_e2e",
        recording=RecordingConfig(
            mode="distributed",
            output_dir=str(tmp_path / "ctl_out"),
            write_mcap=True,
            write_mp4=False,
        ),
        transport=TransportConfig(
            namespace=f"cb_ros2_{port}",
            listen=[endpoint],
            connect=[endpoint],
            publish_full_stream=True,
            start_barrier_ms=100,
            auto_merge=True,
            heartbeat_interval_s=0.15,
            clock_probe_interval_s=0.3,
        ),
        ros2=ROS2Config(
            enabled=True,
            bridge_id="ros2_bridge",
            storage_dir=str(tmp_path / "ros2_store"),
            topics=["/joint_states", "/imu/data"],
        ),
        machines=[
            MachineConfig(
                id="mac_host",
                host="127.0.0.1",
                storage_dir=str(tmp_path / "mac_store"),
                cameras=[
                    CameraConfig(
                        id="cam_0",
                        backend="mock",
                        device_id="mock://0",
                        width=320,
                        height=240,
                        fps=25.0,
                    ),
                    CameraConfig(
                        id="cam_1",
                        backend="mock",
                        device_id="mock://1",
                        width=320,
                        height=240,
                        fps=25.0,
                    ),
                ],
            )
        ],
    )

    mock_ros2 = MockROS2Runtime(monitored_topics=cfg.ros2.topics, synthetic_hz=25.0)
    orchestrator = MultiHostOrchestrator(
        config=cfg,
        listen=[endpoint],
        local_machine_id="mac_host",
    )
    bridge = ROS2BridgeAgent(
        config=cfg,
        connect=[endpoint],
        bridge_id="ros2_bridge",
        runtime=mock_ros2,
    )
    app = create_app(cfg, orchestrator=orchestrator)

    orchestrator.start()
    bridge.start()
    try:
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline:
            snap = orchestrator.get_snapshot()
            online = set(orchestrator.online_machine_ids())
            if (
                online == {"mac_host", "ros2_bridge"}
                and snap["ros2"]["connected"]
                and len(mock_ros2.published_frames) >= 4
            ):
                break
            time.sleep(0.1)

        assert set(orchestrator.online_machine_ids()) == {"mac_host", "ros2_bridge"}
        assert len(mock_ros2.published_frames) >= 4
        # Verify original capture timestamp is preserved on bridged ROS 2 frames
        assert all(f.wall_ns > 1_700_000_000_000_000_000 for f in mock_ros2.published_frames)

        with TestClient(app) as client:
            status = client.get("/api/status").json()
            assert status["ros2"]["connected"] is True
            assert status["ros2"]["bridge_id"] == "ros2_bridge"
            assert len(status["ros2"]["topics"]) == 2
            assert all(t["active"] for t in status["ros2"]["topics"])

            # Start & stop synchronized recording across cameras + ROS 2 bridge
            start_r = client.post("/api/recording/start", json={"session_id": "unified_ros2"})
            assert start_r.status_code == 200
            time.sleep(0.55)
            stop_r = client.post("/api/recording/stop")
            assert stop_r.status_code == 200

            summary = stop_r.json()["summary"]
            merged_path = Path(summary["mcap_path"])
            assert merged_path.exists()
            assert (merged_path.parent / "metadata.yaml").exists()

            # Unified MCAP must contain BOTH camera topics AND ROS 2 topics, sorted by time
            with merged_path.open("rb") as f:
                reader = make_reader(f)
                topics: set[str] = set()
                times: list[int] = []
                for _s, ch, msg in reader.iter_messages():
                    topics.add(ch.topic)
                    times.append(msg.log_time)

            assert topics == {
                "/cam/cam_0/compressed",
                "/cam/cam_1/compressed",
                "/joint_states",
                "/imu/data",
            }
            assert times == sorted(times)
            assert len(times) >= 20
    finally:
        bridge.stop()
        orchestrator.stop()

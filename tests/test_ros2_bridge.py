"""Integration tests for ROS 2 metadata.yaml, Zenoh->ROS 2 bridge, and unified MCAP merge."""

from __future__ import annotations

import socket
import sys
import time
import types
from pathlib import Path
from typing import Any

import pytest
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
from cambridge.ros2 import MockROS2Runtime, RclpyROS2Runtime, ROS2BridgeAgent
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


def test_rclpy_runtime_raw_subscription_and_hz_calculation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """RclpyROS2Runtime subscribes via create_subscription(..., raw=True) and computes Hz."""
    fake_rclpy = types.ModuleType("rclpy")
    fake_qos = types.ModuleType("rclpy.qos")

    class _FakeEnum:
        BEST_EFFORT = "BEST_EFFORT"
        VOLATILE = "VOLATILE"
        KEEP_LAST = "KEEP_LAST"

    class _FakeQoSProfile:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

    fake_qos.ReliabilityPolicy = _FakeEnum
    fake_qos.DurabilityPolicy = _FakeEnum
    fake_qos.HistoryPolicy = _FakeEnum
    fake_qos.QoSProfile = _FakeQoSProfile
    fake_rclpy.qos = fake_qos

    monkeypatch.setitem(sys.modules, "rclpy", fake_rclpy)
    monkeypatch.setitem(sys.modules, "rclpy.qos", fake_qos)

    class _FakeInt64:
        pass

    class _FakeNode:
        """Mimics real rclpy.node.Node (which has NO create_generic_subscription)."""

        def __init__(self) -> None:
            self.created: list[tuple[Any, str, Any, Any, bool]] = []

        def get_topic_names_and_types(self) -> list[tuple[str, list[str]]]:
            return [
                ("/auto/count", ["std_msgs/msg/Int64"]),
                ("/custom/unknown", ["custom_pkg/msg/DoesNotExist"]),
            ]

        def count_publishers(self, topic: str) -> int:
            return 1 if topic in ("/auto/count", "/custom/unknown") else 0

        def create_subscription(
            self,
            msg_type: Any,
            topic: str,
            callback: Any,
            qos_profile: Any,
            *,
            raw: bool = False,
        ) -> dict[str, Any]:
            self.created.append((msg_type, topic, callback, qos_profile, raw))
            return {"topic": topic, "cb": callback}

    rt = RclpyROS2Runtime(monitored_topics=["auto/count", "/custom/unknown"])
    fake_node = _FakeNode()
    rt._node = fake_node

    monkeypatch.setattr(
        RclpyROS2Runtime,
        "_resolve_message_class",
        staticmethod(lambda t: _FakeInt64 if t == "std_msgs/msg/Int64" else None),
    )

    rt._refresh_generic_subscriptions()

    # Should have created a raw subscription for /auto/count (normalized leading slash)
    assert len(fake_node.created) == 1
    msg_cls, sub_topic, cb, qos, is_raw = fake_node.created[0]
    assert msg_cls is _FakeInt64
    assert sub_topic == "/auto/count"
    assert is_raw is True
    assert qos.kwargs["reliability"] == "BEST_EFFORT"
    assert qos.kwargs["durability"] == "VOLATILE"

    # Simulate 10 Hz message arrivals via callback
    base_ns = 10_000_000_000
    cur_ns = base_ns
    monkeypatch.setattr(time, "monotonic_ns", lambda: cur_ns)
    for i in range(11):
        cur_ns = base_ns + i * 100_000_000
        cb(b"\x00\x01\x00\x00")

    statuses = {s.topic: s for s in rt.get_topic_statuses()}
    assert statuses["auto/count"].msg_type == "std_msgs/msg/Int64"
    assert statuses["auto/count"].publishers == 1
    assert statuses["auto/count"].messages_seen == 11
    assert statuses["auto/count"].hz == pytest.approx(10.0, rel=0.02)
    assert statuses["auto/count"].active is True

    # Unknown custom message type shouldn't crash and reports publisher/type cleanly
    assert statuses["/custom/unknown"].msg_type == "custom_pkg/msg/DoesNotExist"
    assert statuses["/custom/unknown"].publishers == 1
    assert statuses["/custom/unknown"].hz == 0.0

    # After 2.5s without messages, a 10 Hz topic decays cleanly to 0.0 Hz
    cur_ns = base_ns + 3_600_000_000
    stale_statuses = {s.topic: s for s in rt.get_topic_statuses()}
    assert stale_statuses["auto/count"].hz == 0.0

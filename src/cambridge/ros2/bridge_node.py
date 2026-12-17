"""ROS 2 bridge node, topic health monitor, and synchronized MCAP recorder.

Runs inside Docker (macOS/Linux) or natively on Linux with ROS 2 (Jazzy/Humble).
Subscribes to CamBridge Zenoh camera frames, republishes them onto ROS 2 as
`sensor_msgs/msg/CompressedImage` preserving original host capture timestamps,
monitors configured ROS 2 topics, and coordinates MCAP recording over Zenoh RPC.
"""

from __future__ import annotations

import json
import logging
import os
import platform
import signal
import struct
import subprocess
import threading
import time
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from mcap.reader import make_reader
from mcap.writer import CompressionType, Writer

from cambridge.calibration import CameraCalibration, load_calibration_yaml
from cambridge.clock import read_chrony_tracking
from cambridge.config import CamBridgeConfig
from cambridge.protocol import CapturedFrame, decode_frame_packet
from cambridge.recorder.ros2_metadata import write_ros2_bag_metadata
from cambridge.storage import has_sufficient_space, read_storage_status
from cambridge.transport import ZenohBus

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class ROS2TopicStatus:
    """Live telemetry for a monitored ROS 2 topic."""

    topic: str
    msg_type: str = ""
    publishers: int = 0
    hz: float = 0.0
    messages_seen: int = 0
    active: bool = False

    def to_dict(self) -> dict[str, object]:
        return {
            "topic": self.topic,
            "msg_type": self.msg_type,
            "publishers": self.publishers,
            "hz": round(self.hz, 2),
            "messages_seen": self.messages_seen,
            "active": self.active,
        }


class ROS2Runtime(ABC):
    """Abstract runtime decoupling Zenoh bridge logic from rclpy for testing."""

    @abstractmethod
    def start(self) -> None:
        """Initialize ROS 2 node / executor."""

    @abstractmethod
    def stop(self) -> None:
        """Stop recording (if active) and tear down ROS 2 node."""

    @abstractmethod
    def publish_compressed_image(self, frame: CapturedFrame) -> None:
        """Publish a CapturedFrame as sensor_msgs/msg/CompressedImage with original stamp."""

    @abstractmethod
    def get_topic_statuses(self) -> list[ROS2TopicStatus]:
        """Return live status (type, publisher count, Hz) of configured ROS 2 topics."""

    @abstractmethod
    def start_bag_recording(
        self,
        session_id: str,
        output_dir: Path,
        topics: list[str],
        start_barrier_ns: int | None = None,
        segment_duration_s: float | None = None,
    ) -> None:
        """Begin recording specified ROS 2 topics to an MCAP file."""

    @abstractmethod
    def stop_bag_recording(self) -> dict[str, object] | None:
        """Stop recording and return summary dict including `mcap_path` and `frames_written`."""


class RclpyROS2Runtime(ROS2Runtime):
    """Production ROS 2 runtime backed by rclpy and `ros2 bag record -s mcap`."""

    def __init__(
        self,
        node_name: str = "cambridge_ros2_bridge",
        monitored_topics: list[str] | None = None,
        qos_best_effort: bool = True,
        domain_id: int | None = None,
        calibrations: dict[str, tuple[str, CameraCalibration]] | None = None,
    ) -> None:
        self._node_name = node_name
        self._monitored_topics = list(monitored_topics or [])
        self._qos_best_effort = qos_best_effort
        self._domain_id = domain_id
        self._calibrations: dict[str, tuple[str, CameraCalibration]] = dict(calibrations or {})

        self._node: Any = None
        self._executor: Any = None
        self._spin_thread: threading.Thread | None = None
        self._pubs: dict[str, Any] = {}
        self._cam_info_pubs: dict[str, Any] = {}
        self._generic_subs: dict[str, Any] = {}
        self._topic_types: dict[str, str] = {}
        self._warned_unresolvable: set[tuple[str, str]] = set()
        self._topic_times: dict[str, deque[int]] = {
            t: deque(maxlen=500) for t in self._monitored_topics
        }
        self._topic_counts: dict[str, int] = {t: 0 for t in self._monitored_topics}
        self._lock = threading.Lock()
        self._running = False

        self._bag_proc: subprocess.Popen[bytes] | None = None
        self._bag_dir: Path | None = None
        self._bag_session_id: str | None = None
        self._bag_started_mono: float = 0.0

    def start(self) -> None:
        if self._running:
            return
        if self._domain_id is not None:
            os.environ.setdefault("ROS_DOMAIN_ID", str(self._domain_id))

        import rclpy
        from rclpy.executors import SingleThreadedExecutor

        if not rclpy.ok():
            rclpy.init()
        self._node = rclpy.create_node(self._node_name)
        self._executor = SingleThreadedExecutor()
        self._executor.add_node(self._node)
        self._running = True

        self._spin_thread = threading.Thread(
            target=self._spin_loop,
            name="cambridge-rclpy-spin",
            daemon=True,
        )
        self._spin_thread.start()
        logger.info("Started rclpy node '%s'", self._node_name)

    def _spin_loop(self) -> None:
        import rclpy

        last_graph_scan = 0.0
        while self._running and rclpy.ok():
            try:
                self._executor.spin_once(timeout_sec=0.1)
            except Exception:
                if self._running:
                    logger.exception("Error in rclpy executor spin")
                break
            now = time.monotonic()
            if now - last_graph_scan >= 1.5:
                last_graph_scan = now
                self._refresh_generic_subscriptions()

    @staticmethod
    def _normalize_topic(topic: str) -> str:
        return topic if topic.startswith("/") else f"/{topic}"

    @staticmethod
    def _resolve_message_class(msg_type: str) -> Any | None:
        try:
            from rosidl_runtime_py.utilities import get_message

            return get_message(msg_type)
        except Exception:
            return None

    def _refresh_generic_subscriptions(self) -> None:
        if self._node is None or not self._monitored_topics:
            return
        from rclpy.qos import DurabilityPolicy, HistoryPolicy, QoSProfile, ReliabilityPolicy

        try:
            graph = dict(self._node.get_topic_names_and_types())
        except Exception:
            return

        # BEST_EFFORT + VOLATILE is RxO-compatible with both RELIABLE and BEST_EFFORT
        # publishers (and both VOLATILE and TRANSIENT_LOCAL durability) across hosts.
        qos = QoSProfile(
            reliability=ReliabilityPolicy.BEST_EFFORT,
            durability=DurabilityPolicy.VOLATILE,
            history=HistoryPolicy.KEEP_LAST,
            depth=10,
        )
        for topic in self._monitored_topics:
            norm_topic = self._normalize_topic(topic)
            types = graph.get(norm_topic) or graph.get(topic)
            if not types:
                continue
            msg_type = types[0]
            prev_type = self._topic_types.get(topic)
            self._topic_types[topic] = msg_type

            # Recreate subscription if the publisher's message type changed.
            if topic in self._generic_subs and prev_type == msg_type:
                continue
            if topic in self._generic_subs:
                old_sub = self._generic_subs.pop(topic)
                try:
                    self._node.destroy_subscription(old_sub)
                except Exception:
                    pass

            cb = lambda _msg, t=topic: self._on_monitored_msg(t)  # noqa: E731
            msg_cls = self._resolve_message_class(msg_type)
            if msg_cls is not None:
                try:
                    self._generic_subs[topic] = self._node.create_subscription(
                        msg_cls,
                        norm_topic,
                        cb,
                        qos,
                        raw=True,
                    )
                    logger.info(
                        "Subscribed (raw) to ROS 2 topic %s (%s) for Hz monitoring",
                        norm_topic,
                        msg_type,
                    )
                    continue
                except Exception:
                    logger.exception(
                        "Failed creating raw subscription for %s (%s)", norm_topic, msg_type
                    )

            # Fallback if a future rclpy exposes create_generic_subscription
            if hasattr(self._node, "create_generic_subscription"):
                try:
                    self._generic_subs[topic] = self._node.create_generic_subscription(
                        norm_topic,
                        msg_type,
                        cb,
                        qos,
                    )
                    continue
                except Exception:
                    logger.debug(
                        "Could not create generic subscription for %s (%s)", norm_topic, msg_type
                    )

            warn_key = (topic, msg_type)
            if warn_key not in self._warned_unresolvable:
                self._warned_unresolvable.add(warn_key)
                logger.warning(
                    "Cannot measure Hz for ROS 2 topic %s (%s): Python message package "
                    "not installed in ROS 2 bridge environment",
                    norm_topic,
                    msg_type,
                )

    def _on_monitored_msg(self, topic: str) -> None:
        now_ns = time.monotonic_ns()
        with self._lock:
            self._topic_times.setdefault(topic, deque(maxlen=500)).append(now_ns)
            self._topic_counts[topic] = self._topic_counts.get(topic, 0) + 1

    def publish_compressed_image(self, frame: CapturedFrame) -> None:
        if self._node is None or not self._running:
            return
        from builtin_interfaces.msg import Time
        from rclpy.qos import HistoryPolicy, QoSProfile, ReliabilityPolicy
        from sensor_msgs.msg import CompressedImage

        pub = self._pubs.get(frame.topic)
        if pub is None:
            qos = QoSProfile(
                reliability=(
                    ReliabilityPolicy.BEST_EFFORT
                    if self._qos_best_effort
                    else ReliabilityPolicy.RELIABLE
                ),
                history=HistoryPolicy.KEEP_LAST,
                depth=5,
            )
            pub = self._node.create_publisher(CompressedImage, frame.topic, qos)
            self._pubs[frame.topic] = pub

        sec, nanosec = divmod(frame.wall_ns, 1_000_000_000)
        stamp = Time(sec=int(sec), nanosec=int(nanosec))
        msg = CompressedImage()
        msg.header.stamp = stamp
        msg.header.frame_id = frame.frame_id
        msg.format = frame.codec
        msg.data = frame.data
        pub.publish(msg)

        calib_entry = self._calibrations.get(frame.camera_id)
        if calib_entry is not None:
            from sensor_msgs.msg import CameraInfo

            info_topic, calib = calib_entry
            info_pub = self._cam_info_pubs.get(info_topic)
            if info_pub is None:
                qos = QoSProfile(
                    reliability=(
                        ReliabilityPolicy.BEST_EFFORT
                        if self._qos_best_effort
                        else ReliabilityPolicy.RELIABLE
                    ),
                    history=HistoryPolicy.KEEP_LAST,
                    depth=5,
                )
                info_pub = self._node.create_publisher(CameraInfo, info_topic, qos)
                self._cam_info_pubs[info_topic] = info_pub
            info_msg = CameraInfo()
            info_msg.header.stamp = stamp
            info_msg.header.frame_id = frame.frame_id
            info_msg.width = calib.width
            info_msg.height = calib.height
            info_msg.distortion_model = calib.distortion_model
            info_msg.d = calib.d
            info_msg.k = calib.k
            info_msg.r = calib.r
            info_msg.p = calib.p
            info_msg.binning_x = calib.binning_x
            info_msg.binning_y = calib.binning_y
            info_pub.publish(info_msg)

    def get_topic_statuses(self) -> list[ROS2TopicStatus]:
        now_ns = time.monotonic_ns()
        window_ns = 5_000_000_000
        graph: dict[str, list[str]] = {}
        if self._node is not None:
            try:
                graph = dict(self._node.get_topic_names_and_types())
            except Exception:
                graph = {}

        results: list[ROS2TopicStatus] = []
        for topic in self._monitored_topics:
            norm_topic = self._normalize_topic(topic)
            pubs = 0
            if self._node is not None:
                try:
                    pubs = int(self._node.count_publishers(norm_topic))
                except Exception:
                    pubs = 0
            msg_type = (
                graph.get(norm_topic)
                or graph.get(topic)
                or [self._topic_types.get(topic, "")]
            )[0]
            with self._lock:
                times = self._topic_times.setdefault(topic, deque(maxlen=500))
                while times and now_ns - times[0] > window_ns:
                    times.popleft()
                hz = 0.0
                if len(times) >= 2:
                    span_ns = times[-1] - times[0]
                    age_ns = now_ns - times[-1]
                    avg_period_ns = span_ns / (len(times) - 1)
                    stale_limit_ns = min(window_ns, max(2_000_000_000, int(2.5 * avg_period_ns)))
                    if span_ns > 50_000_000 and age_ns <= stale_limit_ns:
                        hz = (len(times) - 1) / (span_ns / 1e9)
                elif len(times) == 1 and now_ns - times[0] < 2_000_000_000:
                    hz = 1.0
                seen = self._topic_counts.get(topic, 0)

            results.append(
                ROS2TopicStatus(
                    topic=topic,
                    msg_type=msg_type,
                    publishers=pubs,
                    hz=hz,
                    messages_seen=seen,
                    active=(pubs > 0 or hz > 0.0),
                )
            )
        return results

    def start_bag_recording(
        self,
        session_id: str,
        output_dir: Path,
        topics: list[str],
        start_barrier_ns: int | None = None,
        segment_duration_s: float | None = None,
    ) -> None:
        if self._bag_proc is not None:
            return
        if not topics:
            logger.info("No ROS 2 topics configured to record for session %s", session_id)
            return

        if start_barrier_ns is not None:
            wait_s = (start_barrier_ns - time.time_ns()) / 1e9
            if 0.0 < wait_s <= 5.0:
                time.sleep(wait_s)

        bag_dir = output_dir / session_id / f"{session_id}_ros2_bag"
        bag_dir.parent.mkdir(parents=True, exist_ok=True)
        cmd = ["ros2", "bag", "record", "-s", "mcap", "-o", str(bag_dir)]
        if segment_duration_s is not None and segment_duration_s > 0:
            cmd.extend(["--max-bag-duration", str(max(1, int(round(segment_duration_s))))])
        cmd.extend(topics)
        logger.info("Launching ros2 bag record: %s", " ".join(cmd))
        self._bag_proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        self._bag_dir = bag_dir
        self._bag_session_id = session_id
        self._bag_started_mono = time.monotonic()

    def stop_bag_recording(self) -> dict[str, object] | None:
        proc = self._bag_proc
        bag_dir = self._bag_dir
        sid = self._bag_session_id
        self._bag_proc = None
        self._bag_dir = None
        self._bag_session_id = None

        if proc is None or bag_dir is None or sid is None:
            return None

        try:
            proc.send_signal(signal.SIGINT)
            proc.wait(timeout=10.0)
        except subprocess.TimeoutExpired:
            proc.terminate()
            proc.wait(timeout=5.0)

        duration_s = max(0.0, time.monotonic() - self._bag_started_mono)
        mcap_files = sorted(bag_dir.glob("*.mcap"))
        mcap_paths = [str(p) for p in mcap_files]
        mcap_path: str | None = mcap_paths[0] if mcap_paths else None
        msg_count = 0
        for p in mcap_files:
            try:
                with p.open("rb") as f:
                    summary = make_reader(f).get_summary()
                    if summary and summary.statistics:
                        msg_count += int(summary.statistics.message_count)
            except Exception:
                logger.exception("Could not read ros2 bag MCAP summary from %s", p)

        return {
            "session_id": sid,
            "duration_s": round(duration_s, 3),
            "frames_written": msg_count,
            "frames_dropped": 0,
            "mcap_path": mcap_path,
            "mcap_paths": mcap_paths,
        }

    def stop(self) -> None:
        self._running = False
        self.stop_bag_recording()
        if self._spin_thread is not None:
            self._spin_thread.join(timeout=2.0)
            self._spin_thread = None
        if self._node is not None:
            try:
                self._node.destroy_node()
            except Exception:
                pass
            self._node = None
        self._pubs.clear()
        self._generic_subs.clear()


_STD_STRING_SCHEMA = "string data\n"


def _encode_ros2_string_cdr(text: str) -> bytes:
    raw = text.encode("utf-8") + b"\x00"
    return b"\x00\x01\x00\x00" + struct.pack("<I", len(raw)) + raw


class MockROS2Runtime(ROS2Runtime):
    """In-memory + synthetic MCAP ROS 2 runtime for hardware/Docker-free testing."""

    def __init__(
        self,
        monitored_topics: list[str] | None = None,
        synthetic_hz: float = 20.0,
    ) -> None:
        self._monitored_topics = list(monitored_topics or ["/joint_states", "/imu/data"])
        self._synthetic_hz = synthetic_hz
        self.published_frames: list[CapturedFrame] = []
        self._lock = threading.Lock()
        self._rec_thread: threading.Thread | None = None
        self._rec_stop = threading.Event()
        self._rec_mcap_path: Path | None = None
        self._rec_session_id: str | None = None
        self._rec_count = 0
        self._rec_started_mono = 0.0

    def start(self) -> None:
        return None

    def stop(self) -> None:
        self.stop_bag_recording()

    def publish_compressed_image(self, frame: CapturedFrame) -> None:
        with self._lock:
            self.published_frames.append(frame)

    def get_topic_statuses(self) -> list[ROS2TopicStatus]:
        return [
            ROS2TopicStatus(
                topic=t,
                msg_type="std_msgs/msg/String",
                publishers=1,
                hz=self._synthetic_hz,
                messages_seen=max(1, self._rec_count),
                active=True,
            )
            for t in self._monitored_topics
        ]

    def start_bag_recording(
        self,
        session_id: str,
        output_dir: Path,
        topics: list[str],
        start_barrier_ns: int | None = None,
        segment_duration_s: float | None = None,
    ) -> None:
        if self._rec_thread is not None:
            return
        rec_topics = topics or self._monitored_topics
        bag_dir = output_dir / session_id
        bag_dir.mkdir(parents=True, exist_ok=True)
        mcap_path = bag_dir / f"{session_id}_ros2_topics.mcap"
        self._rec_mcap_path = mcap_path
        self._rec_session_id = session_id
        self._rec_count = 0
        self._rec_started_mono = time.monotonic()
        self._rec_stop.clear()

        def _run() -> None:
            period_s = 1.0 / max(1.0, self._synthetic_hz)
            with mcap_path.open("wb") as f:
                writer = Writer(f, compression=CompressionType.NONE)
                writer.start(profile="ros2", library="cambridge-mock-ros2-0.1.0")
                schema_id = writer.register_schema(
                    name="std_msgs/msg/String",
                    encoding="ros2msg",
                    data=_STD_STRING_SCHEMA.encode("utf-8"),
                )
                channels = {
                    t: writer.register_channel(
                        schema_id=schema_id,
                        topic=t,
                        message_encoding="cdr",
                        metadata={"source": "mock_ros2"},
                    )
                    for t in rec_topics
                }
                seq = 0
                while not self._rec_stop.is_set():
                    now_ns = time.time_ns()
                    if start_barrier_ns is None or now_ns >= start_barrier_ns:
                        for t, ch_id in channels.items():
                            payload = _encode_ros2_string_cdr(f"{t}:{seq}")
                            writer.add_message(
                                channel_id=ch_id,
                                log_time=now_ns,
                                data=payload,
                                publish_time=now_ns,
                                sequence=seq,
                            )
                            self._rec_count += 1
                        seq += 1
                    self._rec_stop.wait(timeout=period_s)
                writer.finish()
            write_ros2_bag_metadata(mcap_path)

        self._rec_thread = threading.Thread(target=_run, name="mock-ros2-rec", daemon=True)
        self._rec_thread.start()

    def stop_bag_recording(self) -> dict[str, object] | None:
        if self._rec_thread is None:
            return None
        self._rec_stop.set()
        self._rec_thread.join(timeout=5.0)
        self._rec_thread = None
        duration_s = max(0.0, time.monotonic() - self._rec_started_mono)
        return {
            "session_id": self._rec_session_id,
            "duration_s": round(duration_s, 3),
            "frames_written": self._rec_count,
            "frames_dropped": 0,
            "mcap_path": str(self._rec_mcap_path) if self._rec_mcap_path else None,
        }


class ROS2BridgeAgent:
    """Zenoh-connected ROS 2 bridge + topic monitor + synchronized MCAP recorder."""

    def __init__(
        self,
        config: CamBridgeConfig,
        connect: list[str] | None = None,
        bridge_id: str | None = None,
        runtime: ROS2Runtime | None = None,
    ) -> None:
        self.config = config
        self.bridge_id = bridge_id or config.ros2.bridge_id
        self._connect = list(connect if connect is not None else config.transport.connect)
        if not self._connect:
            self._connect = ["tcp/127.0.0.1:7447"]

        calibrations: dict[str, tuple[str, CameraCalibration]] = {}
        for cam_cfg in config.enabled_cameras():
            if cam_cfg.calibration_file:
                try:
                    calib = load_calibration_yaml(cam_cfg.calibration_file)
                    info_topic = cam_cfg.camera_info_topic or f"/cam/{cam_cfg.id}/camera_info"
                    calibrations[cam_cfg.id] = (info_topic, calib)
                except Exception:
                    logger.exception(
                        "Failed loading calibration '%s' for %s",
                        cam_cfg.calibration_file,
                        cam_cfg.id,
                    )

        self.runtime: ROS2Runtime = runtime or RclpyROS2Runtime(
            node_name=f"cambridge_{self.bridge_id}",
            monitored_topics=config.ros2.topics,
            qos_best_effort=config.ros2.qos_best_effort,
            domain_id=config.ros2.domain_id,
            calibrations=calibrations,
        )
        self.bus = ZenohBus(
            mode="client",
            connect=self._connect,
            namespace=config.transport.namespace,
        )

        self._hb_pub: Any = None
        self._bridged_topics: set[str] = set()
        self._bridged_frames = 0
        self._session_mcaps: dict[str, list[Path]] = {}
        self._recording_session_id: str | None = None
        self._recording_started_mono = 0.0
        self._storage_full = False
        self._stop_reason: str | None = None
        self._auto_stopped_summary: dict[str, object] | None = None
        self._chrony_cache: dict[str, object] = {"available": False}
        self._last_chrony_check = 0.0
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._hb_thread: threading.Thread | None = None
        self._running = False

    def start(self) -> None:
        if self._running:
            return
        self.runtime.start()
        self.bus.open()
        self._hb_pub = self.bus.declare_publisher(
            self.bus.topics.heartbeat(self.bridge_id),
            drop_on_congestion=True,
        )
        self.bus.subscribe(self.bus.topics.all_camera_frames(), self._on_camera_frame_packet)
        self.bus.register_rpc(self.bus.topics.agent_cmd(self.bridge_id), self._handle_rpc)

        self._stop_event.clear()
        self._running = True
        self._hb_thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"ros2-bridge-hb-{self.bridge_id}",
            daemon=True,
        )
        self._hb_thread.start()
        logger.info(
            "ROS2BridgeAgent '%s' started (connect=%s, topics=%s)",
            self.bridge_id,
            self._connect,
            self.config.ros2.topics,
        )

    def stop(self) -> None:
        self._running = False
        self._stop_event.set()
        if self._hb_thread is not None:
            self._hb_thread.join(timeout=2.0)
            self._hb_thread = None
        self.runtime.stop()
        self.bus.close()
        self._hb_pub = None

    def _on_camera_frame_packet(self, _key_expr: str, payload: bytes) -> None:
        if not self._running:
            return
        frame = decode_frame_packet(payload)
        self.runtime.publish_compressed_image(frame)
        with self._lock:
            self._bridged_topics.add(frame.topic)
            self._bridged_frames += 1

    def _refresh_chrony(self) -> dict[str, object]:
        now = time.monotonic()
        if now - self._last_chrony_check >= 10.0:
            self._last_chrony_check = now
            self._chrony_cache = read_chrony_tracking().to_dict()
        return self._chrony_cache

    def _storage_dir(self) -> Path:
        return Path(self.config.ros2.storage_dir or self.config.recording.output_dir)

    def _check_storage_and_guard(self) -> dict[str, object]:
        st = read_storage_status(
            self._storage_dir(),
            min_free_gb=self.config.recording.min_free_gb,
            warn_free_gb=self.config.recording.warn_free_gb,
        )
        if (
            self.config.recording.min_free_gb > 0
            and st.available
            and st.free_gb <= self.config.recording.min_free_gb
        ):
            with self._lock:
                active_sid = self._recording_session_id
                already_full = self._storage_full
            if active_sid is not None and not already_full:
                reason = (
                    f"Storage full ({st.free_gb:.2f} GB free <= "
                    f"{self.config.recording.min_free_gb:.1f} GB reserve) — "
                    f"stopped recording on {self.bridge_id}"
                )
                logger.error("%s", reason)
                summary = self.runtime.stop_bag_recording()
                if summary:
                    summary["storage_full"] = True
                    summary["stop_reason"] = reason
                    raw_paths = summary.get("mcap_paths") or (
                        [summary["mcap_path"]] if summary.get("mcap_path") else []
                    )
                    paths = [Path(str(p)) for p in raw_paths]
                    if paths:
                        self._session_mcaps[str(summary["session_id"])] = paths
                with self._lock:
                    self._storage_full = True
                    self._stop_reason = reason
                    self._auto_stopped_summary = summary
        return st.to_dict()

    def _heartbeat_loop(self) -> None:
        interval = self.config.transport.heartbeat_interval_s
        while not self._stop_event.is_set():
            try:
                storage_dict = self._check_storage_and_guard()
                topic_statuses = [s.to_dict() for s in self.runtime.get_topic_statuses()]
                with self._lock:
                    active_sid = self._recording_session_id
                    storage_full = self._storage_full
                    stop_reason = self._stop_reason
                    elapsed = (
                        round(time.monotonic() - self._recording_started_mono, 2)
                        if active_sid and not storage_full
                        else 0.0
                    )
                    bridged = sorted(self._bridged_topics)
                    bridged_count = self._bridged_frames

                payload = {
                    "machine_id": self.bridge_id,
                    "role": "ros2",
                    "host": platform.node(),
                    "os": f"{platform.system()} (ROS 2)",
                    "wall_ns": time.time_ns(),
                    "recording": {
                        "active": active_sid is not None and not storage_full,
                        "session_id": active_sid,
                        "elapsed_s": elapsed,
                        "frames_written": 0,
                        "frames_dropped": 0,
                        "storage_full": storage_full,
                        "stop_reason": stop_reason,
                    },
                    "cameras": [],
                    "ros2_topics": topic_statuses,
                    "bridged_cameras": bridged,
                    "bridged_frames": bridged_count,
                    "chrony": self._refresh_chrony(),
                    "storage": storage_dict,
                }
                if self._hb_pub is not None:
                    self._hb_pub.put(json.dumps(payload).encode("utf-8"))
            except Exception:
                logger.exception("Error publishing ROS 2 bridge heartbeat")
            self._stop_event.wait(timeout=interval)

    def _topics_to_record(self) -> list[str]:
        topics = list(self.config.ros2.topics)
        if (
            self.config.recording.mode == "centralized"
            or self.config.ros2.record_bridged_cameras
        ):
            with self._lock:
                for cam_topic in sorted(self._bridged_topics):
                    if cam_topic not in topics:
                        topics.append(cam_topic)
        return topics

    def _handle_rpc(self, req: dict[str, Any]) -> dict[str, Any] | bytes:
        t2_ns = time.time_ns()
        action = req.get("action")

        if action == "clock_ping":
            t3_ns = time.time_ns()
            return {
                "ok": True,
                "machine_id": self.bridge_id,
                "t1_ns": req.get("t1_ns", 0),
                "t2_ns": t2_ns,
                "t3_ns": t3_ns,
                "chrony": self._chrony_cache,
            }

        if action == "prepare":
            storage_dir = self._storage_dir()
            ok_space, st = has_sufficient_space(
                storage_dir,
                min_free_gb=self.config.recording.min_free_gb,
                warn_free_gb=self.config.recording.warn_free_gb,
            )
            if not ok_space:
                return {
                    "ok": False,
                    "storage_full": True,
                    "machine_id": self.bridge_id,
                    "error": (
                        f"Insufficient disk space on {self.bridge_id} "
                        f"({st.free_gb:.2f} GB free <= {self.config.recording.min_free_gb:.1f} GB)"
                    ),
                }
            storage_dir.mkdir(parents=True, exist_ok=True)
            return {
                "ok": True,
                "machine_id": self.bridge_id,
                "role": "ros2",
                "topics": self._topics_to_record(),
            }

        if action == "start":
            sid = str(req.get("session_id", f"ros2_{time.time_ns()}"))
            storage_dir = self._storage_dir()
            topics = self._topics_to_record()
            with self._lock:
                self._storage_full = False
                self._stop_reason = None
                self._auto_stopped_summary = None
            self.runtime.start_bag_recording(
                session_id=sid,
                output_dir=storage_dir,
                topics=topics,
                start_barrier_ns=req.get("start_barrier_ns"),
                segment_duration_s=req.get("segment_duration_s"),
            )
            with self._lock:
                self._recording_session_id = sid
                self._recording_started_mono = time.monotonic()
            return {"ok": True, "machine_id": self.bridge_id, "session_id": sid, "topics": topics}

        if action == "stop":
            with self._lock:
                self._recording_session_id = None
                saved_summary = self._auto_stopped_summary
                self._auto_stopped_summary = None
                self._storage_full = False
                self._stop_reason = None
            summary = (
                saved_summary if saved_summary is not None else self.runtime.stop_bag_recording()
            )
            if summary:
                raw_paths = summary.get("mcap_paths") or (
                    [summary["mcap_path"]] if summary.get("mcap_path") else []
                )
                paths = [Path(str(p)) for p in raw_paths]
                if paths:
                    self._session_mcaps[str(summary["session_id"])] = paths
            return {"ok": True, "machine_id": self.bridge_id, "summary": summary}

        if action == "fetch_mcap_info":
            sid = str(req.get("session_id", ""))
            mcap_paths = [p for p in self._session_mcaps.get(sid, []) if p.exists()]
            if not mcap_paths:
                return {"ok": False, "error": f"No ROS 2 MCAP recorded for session '{sid}'"}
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
                "machine_id": self.bridge_id,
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

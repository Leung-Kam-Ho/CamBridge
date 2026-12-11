"""Tests for the composite multi-camera + ROS 2 HUD MP4 exporter."""

from __future__ import annotations

import io
import struct
from pathlib import Path

import av
import pytest
from mcap.writer import CompressionType, Writer
from PIL import Image

from cambridge.exporter import _plan_video_groups, export_mcap_to_mp4, format_ros2_message
from cambridge.recorder.cdr import (
    ROS2_COMPRESSED_IMAGE_SCHEMA,
    ROS2_COMPRESSED_IMAGE_SCHEMA_NAME,
    encode_compressed_image_cdr,
)


def _encode_joint_state_cdr(stamp_ns: int, names: list[str], positions: list[float]) -> bytes:
    sec, nsec = divmod(stamp_ns, 1_000_000_000)
    buf = bytearray()
    buf.extend(struct.pack("<iII", sec, nsec, 1))
    buf.extend(b"\x00")
    # align 4
    while len(buf) % 4:
        buf.append(0)
    # string[] name
    buf.extend(struct.pack("<I", len(names)))
    for n in names:
        nb = n.encode("utf-8") + b"\x00"
        while len(buf) % 4:
            buf.append(0)
        buf.extend(struct.pack("<I", len(nb)))
        buf.extend(nb)
    # float64[] position
    while len(buf) % 4:
        buf.append(0)
    buf.extend(struct.pack("<I", len(positions)))
    if positions:
        while len(buf) % 8:
            buf.append(0)
        buf.extend(struct.pack(f"<{len(positions)}d", *positions))
    # velocity = [], effort = []
    while len(buf) % 4:
        buf.append(0)
    buf.extend(struct.pack("<II", 0, 0))
    return b"\x00\x01\x00\x00" + bytes(buf)


def test_format_joint_state_cdr() -> None:
    stamp_ns = 1_735_000_000_123_000_000
    raw = _encode_joint_state_cdr(stamp_ns, ["j1", "j2"], [0.5, -1.25])
    txt, hdr_ns = format_ros2_message("sensor_msgs/msg/JointState", raw, 1)
    assert "j1=+0.500" in txt
    assert "j2=-1.250" in txt
    assert hdr_ns == stamp_ns


def test_export_mcap_to_composite_mp4(tmp_path: Path) -> None:
    mcap_path = tmp_path / "session.mcap"
    mp4_path = tmp_path / "composite.mp4"

    # Create a tiny valid JPEG
    img_buf = io.BytesIO()
    Image.new("RGB", (160, 120), (40, 120, 200)).save(img_buf, format="JPEG")
    jpeg = img_buf.getvalue()

    base_ns = 1_735_000_000_000_000_000
    with mcap_path.open("wb") as f:
        writer = Writer(f, compression=CompressionType.NONE)
        writer.start(profile="ros2", library="test")
        img_schema = writer.register_schema(
            name=ROS2_COMPRESSED_IMAGE_SCHEMA_NAME,
            encoding="ros2msg",
            data=ROS2_COMPRESSED_IMAGE_SCHEMA.encode("utf-8"),
        )
        js_schema = writer.register_schema(
            name="sensor_msgs/msg/JointState",
            encoding="ros2msg",
            data=b"std_msgs/Header header\nstring[] name\nfloat64[] position\n",
        )
        ch0 = writer.register_channel(
            topic="/cam/c0/compressed", message_encoding="cdr", schema_id=img_schema
        )
        ch1 = writer.register_channel(
            topic="/cam/c1/compressed", message_encoding="cdr", schema_id=img_schema
        )
        ch_js = writer.register_channel(
            topic="/joint_states", message_encoding="cdr", schema_id=js_schema
        )

        for i in range(6):
            ts = base_ns + i * 50_000_000
            writer.add_message(
                ch0, ts, encode_compressed_image_cdr(ts, "c0", "jpeg", jpeg), ts, i
            )
            writer.add_message(
                ch1, ts, encode_compressed_image_cdr(ts, "c1", "jpeg", jpeg), ts, i
            )
            writer.add_message(
                ch_js, ts, _encode_joint_state_cdr(ts, ["arm_j1"], [0.1 * i]), ts, i
            )
        writer.finish()

    res = export_mcap_to_mp4(
        mcap_path=mcap_path,
        output_path=mp4_path,
        fps=20.0,
        tile_width=320,
        tile_height=240,
    )
    assert mp4_path.exists()
    assert res["width"] == 640
    assert res["height"] == 240
    assert res["frames_encoded"] >= 5
    assert res["ros2_topics"] == ["/joint_states"]

    with av.open(str(mp4_path), mode="r") as container:
        decoded_frames = list(container.decode(video=0))
        assert len(decoded_frames) >= 5
        assert decoded_frames[0].width == 640
        assert decoded_frames[0].height == 240


def test_auto_split_six_1080p_cameras_into_two_4k_videos() -> None:
    topics = [f"/cam/c{i}/compressed" for i in range(6)]
    groups = _plan_video_groups(
        cam_topics=topics,
        tile_width=1920,
        tile_height=1080,
        cols=None,
        split=None,
        per_camera=False,
    )
    assert len(groups) == 2
    assert groups[0] == (topics[:3], 2, 2)  # 3840x2160 (4K UHD)
    assert groups[1] == (topics[3:], 2, 2)  # 3840x2160 (4K UHD)

    per_cam = _plan_video_groups(
        cam_topics=topics,
        tile_width=1920,
        tile_height=1080,
        cols=None,
        split=None,
        per_camera=True,
    )
    assert len(per_cam) == 6
    assert all(cols == 1 and rows == 1 for _ts, cols, rows in per_cam)


def test_export_split_into_two_mp4_files(tmp_path: Path) -> None:
    mcap_path = tmp_path / "session.mcap"
    mp4_base = tmp_path / "out.mp4"

    img_buf = io.BytesIO()
    Image.new("RGB", (160, 120), (80, 160, 220)).save(img_buf, format="JPEG")
    jpeg = img_buf.getvalue()

    base_ns = 1_735_000_000_000_000_000
    with mcap_path.open("wb") as f:
        writer = Writer(f, compression=CompressionType.NONE)
        writer.start(profile="ros2", library="test")
        img_schema = writer.register_schema(
            name=ROS2_COMPRESSED_IMAGE_SCHEMA_NAME,
            encoding="ros2msg",
            data=ROS2_COMPRESSED_IMAGE_SCHEMA.encode("utf-8"),
        )
        channels = [
            writer.register_channel(
                topic=f"/cam/c{i}/compressed", message_encoding="cdr", schema_id=img_schema
            )
            for i in range(4)
        ]
        for step in range(4):
            ts = base_ns + step * 50_000_000
            for idx, ch in enumerate(channels):
                writer.add_message(
                    ch, ts, encode_compressed_image_cdr(ts, f"c{idx}", "jpeg", jpeg), ts, step
                )
        writer.finish()

    res = export_mcap_to_mp4(
        mcap_path=mcap_path,
        output_path=mp4_base,
        fps=20.0,
        tile_width=320,
        tile_height=240,
        split=2,
    )
    assert len(res["outputs"]) == 2
    for item in res["outputs"]:
        p = Path(str(item["path"]))
        assert p.exists()
        assert p.stat().st_size > 0
        assert len(item["cameras"]) == 2


def test_parallel_multi_worker_export_and_concat(tmp_path: Path) -> None:
    mcap_path = tmp_path / "long.mcap"
    mp4_path = tmp_path / "parallel.mp4"

    img_buf = io.BytesIO()
    Image.new("RGB", (160, 120), (120, 80, 200)).save(img_buf, format="JPEG")
    jpeg = img_buf.getvalue()

    base_ns = 1_735_000_000_000_000_000
    with mcap_path.open("wb") as f:
        writer = Writer(f, compression=CompressionType.NONE)
        writer.start(profile="ros2", library="test")
        img_schema = writer.register_schema(
            name=ROS2_COMPRESSED_IMAGE_SCHEMA_NAME,
            encoding="ros2msg",
            data=ROS2_COMPRESSED_IMAGE_SCHEMA.encode("utf-8"),
        )
        ch0 = writer.register_channel(
            topic="/cam/c0/compressed", message_encoding="cdr", schema_id=img_schema
        )
        for i in range(60):
            ts = base_ns + i * 33_333_333
            writer.add_message(
                ch0, ts, encode_compressed_image_cdr(ts, "c0", "jpeg", jpeg), ts, i
            )
        writer.finish()

    progress_updates: list[tuple[int, int]] = []
    res = export_mcap_to_mp4(
        mcap_path=mcap_path,
        output_path=mp4_path,
        fps=30.0,
        tile_width=320,
        tile_height=240,
        workers=3,
        on_progress=lambda d, t: progress_updates.append((d, t)),
    )
    assert res["workers"] == 3
    assert mp4_path.exists()
    assert progress_updates[-1][0] == progress_updates[-1][1]

    with av.open(str(mp4_path), mode="r") as container:
        decoded_frames = list(container.decode(video=0))
        assert len(decoded_frames) == res["frames_encoded"]
        assert len(decoded_frames) >= 58


def test_format_std_msgs_scalars_and_arrays() -> None:
    hdr = b"\x00\x01\x00\x00"
    assert format_ros2_message("std_msgs/msg/Int64", hdr + struct.pack("<q", 42), 9) == ("42", None)
    assert format_ros2_message(
        "std_msgs/msg/Int64", hdr + struct.pack("<q", -9876543210), 10
    ) == ("-9876543210", None)
    assert format_ros2_message("std_msgs/msg/Int32", hdr + struct.pack("<i", -7), 1) == ("-7", None)
    assert format_ros2_message("std_msgs/msg/UInt16", hdr + struct.pack("<H", 65000), 1) == (
        "65000",
        None,
    )
    assert format_ros2_message("std_msgs/msg/Bool", hdr + struct.pack("<?", True), 1) == (
        "True",
        None,
    )
    assert format_ros2_message("std_msgs/msg/Float64", hdr + struct.pack("<d", 3.14159), 1) == (
        "3.142",
        None,
    )

    # Int64MultiArray: dim=[] (u32 0), data_offset=0 (u32 0), data=[10, 20, 30]
    arr_payload = (
        hdr + struct.pack("<III", 0, 0, 3) + b"\x00\x00\x00\x00" + struct.pack("<3q", 10, 20, 30)
    )
    assert format_ros2_message("std_msgs/msg/Int64MultiArray", arr_payload, 1) == (
        "[10,20,30]",
        None,
    )


def test_format_custom_ros2msg_schema_cdr() -> None:
    schema = (
        b"# Robot status message\n"
        b"uint8 MODE_AUTO=1\n"
        b"int64[] servo [1500,1500]\n"
        b"string relay \"00000000\"\n"
        b"float64 roll_angle 0.0\n"
        b"int64 lazer 0\n"
        b"bool connected false\n"
    )
    buf = bytearray()
    # int64[] servo = [1500, 1520]
    buf.extend(struct.pack("<I", 2))
    buf.extend(b"\x00\x00\x00\x00")  # align 8
    buf.extend(struct.pack("<2q", 1500, 1520))
    # string relay = "1010"
    relay_b = b"1010\x00"
    buf.extend(struct.pack("<I", len(relay_b)))
    buf.extend(relay_b)
    # float64 roll_angle = 12.5
    while len(buf) % 8:
        buf.append(0)
    buf.extend(struct.pack("<d", 12.5))
    # int64 lazer = 88
    buf.extend(struct.pack("<q", 88))
    # bool connected = True
    buf.extend(struct.pack("<?", True))

    txt, hdr_ns = format_ros2_message(
        "custom_interfaces/msg/RobotStatus",
        b"\x00\x01\x00\x00" + bytes(buf),
        5,
        schema_data=schema,
        schema_encoding="ros2msg",
    )
    assert hdr_ns is None
    assert "servo=[1500,1520]" in txt
    assert "relay=1010" in txt
    assert "roll_angle=12.5" in txt
    assert "lazer=88" in txt
    assert "connected=True" in txt


@pytest.mark.parametrize("quality", ["high", "lossless"])
def test_export_quality_presets_and_validation(tmp_path: Path, quality: str) -> None:
    mcap_path = tmp_path / "sample.mcap"
    mp4_path = tmp_path / f"out_{quality}.mp4"

    img_buf = io.BytesIO()
    Image.new("RGB", (160, 120), (123, 45, 67)).save(img_buf, format="JPEG")
    jpeg = img_buf.getvalue()

    base_ns = 1_735_000_000_000_000_000
    with mcap_path.open("wb") as f:
        writer = Writer(f, compression=CompressionType.NONE)
        writer.start(profile="ros2", library="test")
        img_schema = writer.register_schema(
            name=ROS2_COMPRESSED_IMAGE_SCHEMA_NAME,
            encoding="ros2msg",
            data=ROS2_COMPRESSED_IMAGE_SCHEMA.encode("utf-8"),
        )
        ch0 = writer.register_channel(
            topic="/cam/c0/compressed", message_encoding="cdr", schema_id=img_schema
        )
        for i in range(50):
            ts = base_ns + i * 33_333_333
            writer.add_message(
                ch0, ts, encode_compressed_image_cdr(ts, "c0", "jpeg", jpeg), ts, i
            )
        writer.finish()

    custom_tmp = tmp_path / "custom_tmp"
    res = export_mcap_to_mp4(
        mcap_path=mcap_path,
        output_path=mp4_path,
        fps=30.0,
        tile_width=160,
        tile_height=120,
        quality=quality,
        workers=2,
        temp_dir=custom_tmp,
    )
    assert custom_tmp.exists()
    assert list(custom_tmp.iterdir()) == []  # temp subdir cleaned up after export
    assert res["quality"] == quality
    assert mp4_path.exists()
    with av.open(str(mp4_path), mode="r") as container:
        frames = list(container.decode(video=0))
        assert len(frames) == res["frames_encoded"]
        assert frames[0].width == 160
        assert frames[0].height == 120

    with pytest.raises(ValueError, match="Unsupported quality preset"):
        export_mcap_to_mp4(mcap_path=mcap_path, output_path=mp4_path, quality="ultra")

"""Export a multi-camera + ROS 2 MCAP recording into a single composite MP4 video.

Lays out all `sensor_msgs/msg/CompressedImage` topics in a synchronized grid and
overlays decoded ROS 2 messages (e.g. JointState, Imu, Twist, String) in a
semi-transparent HUD box in the bottom-left corner.
"""

from __future__ import annotations

import io
import logging
import math
import struct
from fractions import Fraction
from pathlib import Path
from typing import Any

import av
from mcap.reader import make_reader
from PIL import Image, ImageDraw, ImageFont

from cambridge.recorder.cdr import (
    ROS2_COMPRESSED_IMAGE_SCHEMA_NAME,
    decode_compressed_image_cdr,
)

logger = logging.getLogger(__name__)


class _CDRReader:
    """Minimal OMG CDR v1 little-endian reader for common ROS 2 messages."""

    def __init__(self, raw: bytes) -> None:
        if len(raw) < 4 or raw[:2] != b"\x00\x01":
            raise ValueError("Unsupported CDR header")
        self._buf = memoryview(raw)[4:]
        self._pos = 0

    def _align(self, n: int) -> None:
        rem = self._pos % n
        if rem:
            self._pos += n - rem

    def read_u32(self) -> int:
        self._align(4)
        (v,) = struct.unpack_from("<I", self._buf, self._pos)
        self._pos += 4
        return int(v)

    def read_i32(self) -> int:
        self._align(4)
        (v,) = struct.unpack_from("<i", self._buf, self._pos)
        self._pos += 4
        return int(v)

    def read_string(self) -> str:
        length = self.read_u32()
        if length == 0:
            return ""
        raw = bytes(self._buf[self._pos : self._pos + length]).rstrip(b"\x00")
        self._pos += length
        return raw.decode("utf-8", errors="replace")

    def read_header(self) -> tuple[int, int, str]:
        sec = self.read_i32()
        nanosec = self.read_u32()
        frame_id = self.read_string()
        return sec, nanosec, frame_id

    def read_string_seq(self) -> list[str]:
        count = self.read_u32()
        return [self.read_string() for _ in range(count)]

    def read_f64_seq(self) -> list[float]:
        count = self.read_u32()
        if count == 0:
            return []
        self._align(8)
        vals = list(struct.unpack_from(f"<{count}d", self._buf, self._pos))
        self._pos += 8 * count
        return vals

    def read_f64_fixed(self, count: int) -> list[float]:
        self._align(8)
        vals = list(struct.unpack_from(f"<{count}d", self._buf, self._pos))
        self._pos += 8 * count
        return vals


def format_ros2_message(schema_name: str, data: bytes, msg_count: int) -> str:
    """Decode common ROS 2 CDR message types into compact human-readable text."""
    try:
        r = _CDRReader(data)
        if schema_name == "sensor_msgs/msg/JointState":
            _sec, _nsec, _fid = r.read_header()
            names = r.read_string_seq()
            positions = r.read_f64_seq()
            velocities = r.read_f64_seq()
            efforts = r.read_f64_seq()

            parts: list[str] = []
            n = max(len(names), len(positions))
            for i in range(min(n, 8)):
                label = names[i] if i < len(names) else f"j{i}"
                pos = f"{positions[i]:+.3f}" if i < len(positions) else "-"
                if i < len(velocities):
                    parts.append(f"{label}={pos} (v={velocities[i]:+.2f})")
                elif i < len(efforts):
                    parts.append(f"{label}={pos} (e={efforts[i]:+.2f})")
                else:
                    parts.append(f"{label}={pos}")
            if n > 8:
                parts.append(f"...+{n - 8} more")
            return "  ".join(parts) if parts else f"empty JointState (#{msg_count})"

        if schema_name == "sensor_msgs/msg/Imu":
            _sec, _nsec, _fid = r.read_header()
            q = r.read_f64_fixed(4)
            _ = r.read_f64_fixed(9)
            gyro = r.read_f64_fixed(3)
            _ = r.read_f64_fixed(9)
            acc = r.read_f64_fixed(3)
            return (
                f"acc=({acc[0]:+.2f},{acc[1]:+.2f},{acc[2]:+.2f}) "
                f"gyro=({gyro[0]:+.2f},{gyro[1]:+.2f},{gyro[2]:+.2f}) "
                f"q=({q[0]:+.2f},{q[1]:+.2f},{q[2]:+.2f},{q[3]:+.2f})"
            )

        if schema_name == "geometry_msgs/msg/Twist":
            lin = r.read_f64_fixed(3)
            ang = r.read_f64_fixed(3)
            return (
                f"lin=({lin[0]:+.2f},{lin[1]:+.2f},{lin[2]:+.2f}) "
                f"ang=({ang[0]:+.2f},{ang[1]:+.2f},{ang[2]:+.2f})"
            )

        if schema_name == "geometry_msgs/msg/TwistStamped":
            _sec, _nsec, _fid = r.read_header()
            lin = r.read_f64_fixed(3)
            ang = r.read_f64_fixed(3)
            return (
                f"lin=({lin[0]:+.2f},{lin[1]:+.2f},{lin[2]:+.2f}) "
                f"ang=({ang[0]:+.2f},{ang[1]:+.2f},{ang[2]:+.2f})"
            )

        if schema_name == "std_msgs/msg/String":
            txt = r.read_string()
            return txt if len(txt) <= 90 else txt[:87] + "..."

    except Exception:
        pass

    short_schema = schema_name.split("/")[-1] if schema_name else "msg"
    return f"{short_schema} #{msg_count} ({len(data)} B)"


def _load_font(size: int) -> Any:
    """Load a crisp monospace font if available on macOS/Linux, else Pillow default."""
    candidates = [
        "/System/Library/Fonts/Menlo.ttc",
        "/System/Library/Fonts/SFNSMono.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationMono-Regular.ttf",
    ]
    for path in candidates:
        if Path(path).exists():
            try:
                return ImageFont.truetype(path, size=size)
            except Exception:
                continue
    return ImageFont.load_default()


def _decode_tile(jpeg_bytes: bytes, tile_w: int, tile_h: int) -> Image.Image:
    """Decode JPEG bytes and letterbox-fit into (tile_w, tile_h) RGB image."""
    src = Image.open(io.BytesIO(jpeg_bytes)).convert("RGB")
    if src.size == (tile_w, tile_h):
        return src
    src.thumbnail((tile_w, tile_h), Image.Resampling.BILINEAR)
    canvas = Image.new("RGB", (tile_w, tile_h), (12, 16, 24))
    ox = (tile_w - src.width) // 2
    oy = (tile_h - src.height) // 2
    canvas.paste(src, (ox, oy))
    return canvas


def _open_mp4_encoder(
    output_path: Path,
    width: int,
    height: int,
    fps: float,
) -> tuple[Any, Any]:
    """Open an H.264 MP4 container with broad playback compatibility (QuickTime/VLC)."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    container = av.open(str(output_path), mode="w", options={"movflags": "faststart"})
    fps_int = max(1, int(round(fps)))

    # Ensure even dimensions required by yuv420p H.264
    enc_w = width + (width % 2)
    enc_h = height + (height % 2)

    stream: Any = None
    for codec_name in ("libx264", "h264_videotoolbox", "mpeg4"):
        try:
            s = container.add_stream(codec_name, rate=fps_int)
            s.width = enc_w
            s.height = enc_h
            s.pix_fmt = "yuv420p"
            s.time_base = Fraction(1, fps_int)
            if codec_name == "libx264":
                s.options = {"preset": "veryfast", "crf": "20"}
            elif codec_name == "h264_videotoolbox":
                s.bit_rate = 12_000_000
            stream = s
            break
        except Exception:
            continue
    if stream is None:
        container.close()
        raise RuntimeError("Could not initialize an MP4 video stream encoder in PyAV.")
    return container, stream


def export_mcap_to_mp4(
    mcap_path: str | Path,
    output_path: str | Path,
    fps: float = 30.0,
    tile_width: int = 640,
    tile_height: int = 480,
    cols: int | None = None,
    show_tile_labels: bool = True,
) -> dict[str, object]:
    """Render all cameras + bottom-left ROS 2 message HUD from an MCAP into one MP4."""
    src_path = Path(mcap_path)
    out_path = Path(output_path)

    # Pass 1: Read summary to discover camera topics, ROS 2 topics, and time bounds
    with src_path.open("rb") as f:
        reader = make_reader(f)
        summary = reader.get_summary()
        if summary is None or summary.statistics is None or summary.statistics.message_count == 0:
            raise ValueError(f"MCAP file '{src_path}' contains no messages.")

        start_ns = int(summary.statistics.message_start_time)
        end_ns = int(summary.statistics.message_end_time)

        cam_topics: list[str] = []
        ros2_topics: dict[str, str] = {}
        for ch in summary.channels.values():
            schema = summary.schemas.get(ch.schema_id)
            sname = schema.name if schema is not None else ""
            if sname == ROS2_COMPRESSED_IMAGE_SCHEMA_NAME:
                cam_topics.append(ch.topic)
            elif sname != "sensor_msgs/msg/CameraInfo":
                ros2_topics[ch.topic] = sname

    cam_topics.sort()
    if not cam_topics:
        raise ValueError(f"No {ROS2_COMPRESSED_IMAGE_SCHEMA_NAME} topics found in '{src_path}'.")

    num_cams = len(cam_topics)
    if cols is not None:
        grid_cols = cols
    else:
        grid_cols = min(3, num_cams) if num_cams <= 6 else math.ceil(math.sqrt(num_cams))
    grid_cols = max(1, grid_cols)
    grid_rows = math.ceil(num_cams / grid_cols)

    canvas_w = grid_cols * tile_width
    canvas_h = grid_rows * tile_height
    canvas_w += canvas_w % 2
    canvas_h += canvas_h % 2

    font_title = _load_font(15)
    font_hud = _load_font(16)
    font_hud_hdr = _load_font(15)

    step_ns = int(1_000_000_000 / max(1.0, fps))
    duration_s = max(0.0, (end_ns - start_ns) / 1e9)
    total_out_frames = max(1, int(math.ceil((end_ns - start_ns) / step_ns)) + 1)

    container, stream = _open_mp4_encoder(out_path, canvas_w, canvas_h, fps)
    try:
        with src_path.open("rb") as f:
            reader = make_reader(f)
            msg_iter = reader.iter_messages()
            pending = next(msg_iter, None)

            latest_tiles: dict[str, Image.Image] = {}
            latest_raw_jpeg: dict[str, bytes] = {}
            dirty_cams: set[str] = set()
            ros2_latest: dict[str, str] = {t: "(waiting...)" for t in sorted(ros2_topics)}
            ros2_counts: dict[str, int] = {t: 0 for t in ros2_topics}

            placeholder = Image.new("RGB", (tile_width, tile_height), (15, 20, 30))
            p_draw = ImageDraw.Draw(placeholder)
            p_draw.text(
                (20, tile_height // 2 - 8),
                "Waiting for frame...",
                fill=(100, 116, 139),
                font=font_title,
            )

            frames_encoded = 0
            for frame_idx in range(total_out_frames):
                t_cur_ns = start_ns + frame_idx * step_ns

                # Consume all MCAP messages up to t_cur_ns
                while pending is not None and pending[2].log_time <= t_cur_ns:
                    schema, channel, msg = pending
                    sname = schema.name if schema is not None else ""
                    topic = channel.topic
                    if sname == ROS2_COMPRESSED_IMAGE_SCHEMA_NAME:
                        try:
                            dec = decode_compressed_image_cdr(msg.data)
                            if dec.format.lower() in ("jpeg", "jpg", "mjpeg"):
                                latest_raw_jpeg[topic] = dec.data
                                dirty_cams.add(topic)
                        except Exception:
                            logger.debug("Skipping undecodable CompressedImage on %s", topic)
                    elif topic in ros2_topics:
                        ros2_counts[topic] = ros2_counts.get(topic, 0) + 1
                        ros2_latest[topic] = format_ros2_message(
                            sname, msg.data, ros2_counts[topic]
                        )
                    pending = next(msg_iter, None)

                # Decode only tiles that received a new frame
                for topic in dirty_cams:
                    try:
                        latest_tiles[topic] = _decode_tile(
                            latest_raw_jpeg[topic], tile_width, tile_height
                        )
                    except Exception:
                        logger.debug("Failed decoding JPEG tile for %s", topic)
                dirty_cams.clear()

                # Composite camera grid
                canvas = Image.new("RGBA", (canvas_w, canvas_h), (8, 12, 20, 255))
                for idx, topic in enumerate(cam_topics):
                    r = idx // grid_cols
                    c = idx % grid_cols
                    x0 = c * tile_width
                    y0 = r * tile_height
                    tile = latest_tiles.get(topic, placeholder)
                    canvas.paste(tile, (x0, y0))

                    if show_tile_labels:
                        overlay = Image.new("RGBA", (tile_width, 28), (0, 0, 0, 150))
                        canvas.alpha_composite(overlay, (x0, y0))
                        draw_lbl = ImageDraw.Draw(canvas)
                        draw_lbl.text(
                            (x0 + 10, y0 + 6),
                            topic,
                            fill=(226, 232, 240, 255),
                            font=font_title,
                        )

                # Draw grid divider lines
                grid_draw = ImageDraw.Draw(canvas)
                for c in range(1, grid_cols):
                    gx = c * tile_width
                    grid_draw.line([(gx, 0), (gx, canvas_h)], fill=(38, 50, 69, 255), width=2)
                for r in range(1, grid_rows):
                    gy = r * tile_height
                    grid_draw.line([(0, gy), (canvas_w, gy)], fill=(38, 50, 69, 255), width=2)

                # Bottom-left ROS 2 telemetry HUD overlay
                elapsed_s = (t_cur_ns - start_ns) / 1e9
                time_line = (
                    f"TIME  {elapsed_s:06.2f}s / {duration_s:06.2f}s   "
                    f"(frame {frame_idx + 1}/{total_out_frames})"
                )
                hud_lines: list[tuple[str, tuple[int, int, int, int]]] = [
                    (time_line, (56, 189, 248, 255))
                ]
                for topic in sorted(ros2_topics):
                    hud_lines.append((f"{topic}: {ros2_latest[topic]}", (226, 232, 240, 255)))

                pad_x, pad_y = 14, 10
                line_h = 22
                max_text_w = 0
                measure = ImageDraw.Draw(canvas)
                for text, _color in hud_lines:
                    bbox = measure.textbbox((0, 0), text, font=font_hud)
                    max_text_w = max(max_text_w, int(bbox[2] - bbox[0]))

                box_w = min(canvas_w - 28, max(360, max_text_w + pad_x * 2))
                box_h = pad_y * 2 + len(hud_lines) * line_h
                box_x = 14
                box_y = canvas_h - box_h - 14

                hud_bg = Image.new("RGBA", (box_w, box_h), (10, 15, 28, 200))
                hud_draw = ImageDraw.Draw(hud_bg)
                hud_draw.rectangle(
                    [(0, 0), (box_w - 1, box_h - 1)],
                    outline=(56, 189, 248, 180),
                    width=2,
                )
                for i, (text, color) in enumerate(hud_lines):
                    fnt = font_hud_hdr if i == 0 else font_hud
                    hud_draw.text((pad_x, pad_y + i * line_h), text, fill=color, font=fnt)

                canvas.alpha_composite(hud_bg, (box_x, box_y))

                rgb_frame = av.VideoFrame.from_image(canvas.convert("RGB"))
                rgb_frame.pts = frame_idx
                for packet in stream.encode(rgb_frame):
                    container.mux(packet)
                frames_encoded += 1

            # Flush encoder
            for packet in stream.encode():
                container.mux(packet)
    finally:
        container.close()

    return {
        "output_path": str(out_path),
        "width": canvas_w,
        "height": canvas_h,
        "fps": fps,
        "frames_encoded": frames_encoded,
        "duration_s": round(duration_s, 3),
        "camera_topics": cam_topics,
        "ros2_topics": sorted(ros2_topics.keys()),
    }

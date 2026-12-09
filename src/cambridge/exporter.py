"""Export a multi-camera + ROS 2 MCAP recording into synchronized MP4 video(s).

Supports full-resolution 1920x1080 tiles with automatic 4K-safe splitting (e.g.
6 x 1080p cameras -> two synchronized 3840x2160 4K UHD MP4s of 3 cameras each),
single-file export, or per-camera 1080p MP4 export. Overlays UTC wall-clock
timestamps and decoded ROS 2 messages in a bottom-left HUD box.
"""

from __future__ import annotations

import io
import logging
import math
import struct
import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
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

# Standard H.264 Level 5.1 / 4K UHD ceiling for universal hardware playback (QuickTime/VLC/browser)
_MAX_H264_WIDTH = 4096
_MAX_H264_HEIGHT = 2160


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


def _fmt_utc_full(wall_ns: int) -> str:
    dt = datetime.fromtimestamp(wall_ns / 1e9, tz=UTC)
    return dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{dt.microsecond // 1000:03d} UTC"


def _fmt_utc_hms(wall_ns: int) -> str:
    dt = datetime.fromtimestamp(wall_ns / 1e9, tz=UTC)
    return dt.strftime("%H:%M:%S.") + f"{dt.microsecond // 1000:03d}"


def format_ros2_message(
    schema_name: str, data: bytes, msg_count: int
) -> tuple[str, int | None]:
    """Decode common ROS 2 CDR message types into (human_text, header_stamp_ns_or_None)."""
    try:
        r = _CDRReader(data)
        if schema_name == "sensor_msgs/msg/JointState":
            sec, nsec, _fid = r.read_header()
            hdr_ns = (sec * 1_000_000_000 + nsec) if (sec > 0 or nsec > 0) else None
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
            return ("  ".join(parts) if parts else f"empty JointState (#{msg_count})"), hdr_ns

        if schema_name == "sensor_msgs/msg/Imu":
            sec, nsec, _fid = r.read_header()
            hdr_ns = (sec * 1_000_000_000 + nsec) if (sec > 0 or nsec > 0) else None
            q = r.read_f64_fixed(4)
            _ = r.read_f64_fixed(9)
            gyro = r.read_f64_fixed(3)
            _ = r.read_f64_fixed(9)
            acc = r.read_f64_fixed(3)
            text = (
                f"acc=({acc[0]:+.2f},{acc[1]:+.2f},{acc[2]:+.2f}) "
                f"gyro=({gyro[0]:+.2f},{gyro[1]:+.2f},{gyro[2]:+.2f}) "
                f"q=({q[0]:+.2f},{q[1]:+.2f},{q[2]:+.2f},{q[3]:+.2f})"
            )
            return text, hdr_ns

        if schema_name == "geometry_msgs/msg/Twist":
            lin = r.read_f64_fixed(3)
            ang = r.read_f64_fixed(3)
            text = (
                f"lin=({lin[0]:+.2f},{lin[1]:+.2f},{lin[2]:+.2f}) "
                f"ang=({ang[0]:+.2f},{ang[1]:+.2f},{ang[2]:+.2f})"
            )
            return text, None

        if schema_name == "geometry_msgs/msg/TwistStamped":
            sec, nsec, _fid = r.read_header()
            hdr_ns = (sec * 1_000_000_000 + nsec) if (sec > 0 or nsec > 0) else None
            lin = r.read_f64_fixed(3)
            ang = r.read_f64_fixed(3)
            text = (
                f"lin=({lin[0]:+.2f},{lin[1]:+.2f},{lin[2]:+.2f}) "
                f"ang=({ang[0]:+.2f},{ang[1]:+.2f},{ang[2]:+.2f})"
            )
            return text, hdr_ns

        if schema_name == "std_msgs/msg/String":
            txt = r.read_string()
            return (txt if len(txt) <= 90 else txt[:87] + "..."), None

    except Exception:
        pass

    short_schema = schema_name.split("/")[-1] if schema_name else "msg"
    return f"{short_schema} #{msg_count} ({len(data)} B)", None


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
    """Open an H.264 MP4 container with hardware acceleration on macOS when available."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    container = av.open(str(output_path), mode="w", options={"movflags": "faststart"})
    fps_int = max(1, int(round(fps)))

    enc_w = width + (width % 2)
    enc_h = height + (height % 2)

    codecs = (
        ("h264_videotoolbox", "libx264", "mpeg4")
        if sys.platform == "darwin"
        else ("libx264", "mpeg4")
    )
    stream: Any = None
    for codec_name in codecs:
        try:
            s = container.add_stream(codec_name, rate=fps_int)
            s.width = enc_w
            s.height = enc_h
            s.pix_fmt = "yuv420p"
            s.time_base = Fraction(1, fps_int)
            if codec_name == "libx264":
                s.options = {"preset": "veryfast", "crf": "20"}
            elif codec_name == "h264_videotoolbox":
                # Scale bitrate sensibly for 1080p vs 4K UHD
                pixels = enc_w * enc_h
                s.bit_rate = 24_000_000 if pixels >= 3840 * 2160 else 12_000_000
                s.options = {"allow_sw": "1"}
            stream = s
            break
        except Exception:
            continue
    if stream is None:
        container.close()
        raise RuntimeError("Could not initialize an MP4 video stream encoder in PyAV.")
    return container, stream


def _plan_video_groups(
    cam_topics: list[str],
    tile_width: int,
    tile_height: int,
    cols: int | None,
    split: int | None,
    per_camera: bool,
) -> list[tuple[list[str], int, int]]:
    """Return list of (group_topics, grid_cols, grid_rows) for each output MP4."""
    n = len(cam_topics)
    if per_camera:
        return [([t], 1, 1) for t in cam_topics]

    if split is None:
        # Auto-split when a single grid would exceed standard 4K UHD (4096x2160)
        max_cols_4k = max(1, _MAX_H264_WIDTH // tile_width)
        max_rows_4k = max(1, _MAX_H264_HEIGHT // tile_height)
        max_per_4k = max(1, max_cols_4k * max_rows_4k)
        num_parts = max(1, math.ceil(n / max_per_4k))
    else:
        num_parts = max(1, min(split, n))

    # Balance cameras evenly across parts (e.g., 6 cams / 2 parts -> 3 + 3)
    base_size, rem = divmod(n, num_parts)
    groups: list[tuple[list[str], int, int]] = []
    idx = 0
    for p in range(num_parts):
        size = base_size + (1 if p < rem else 0)
        chunk = cam_topics[idx : idx + size]
        idx += size

        if cols is not None:
            g_cols = max(1, min(cols, len(chunk)))
        else:
            # Prefer layouts that stay within 4K width when possible (e.g., 3x 1080p -> 2x2 4K UHD)
            max_cols_4k = max(1, _MAX_H264_WIDTH // tile_width)
            natural_cols = (
                min(3, len(chunk)) if len(chunk) <= 6 else math.ceil(math.sqrt(len(chunk)))
            )
            g_cols = min(natural_cols, max_cols_4k)
        g_cols = max(1, g_cols)
        g_rows = math.ceil(len(chunk) / g_cols)
        groups.append((chunk, g_cols, g_rows))
    return groups


@dataclass
class _OutputPart:
    path: Path
    cam_topics: list[str]
    grid_cols: int
    grid_rows: int
    canvas_w: int
    canvas_h: int
    container: Any
    stream: Any


def _sanitize_topic_stem(topic: str) -> str:
    clean = topic.strip("/").replace("/", "_")
    return clean or "camera"


def export_mcap_to_mp4(
    mcap_path: str | Path,
    output_path: str | Path,
    fps: float = 30.0,
    tile_width: int = 1920,
    tile_height: int = 1080,
    cols: int | None = None,
    split: int | None = None,
    per_camera: bool = False,
    show_tile_labels: bool = True,
    on_progress: Callable[[int, int], None] | None = None,
) -> dict[str, object]:
    """Render all cameras + bottom-left UTC & ROS 2 HUD from an MCAP into 1 or more MP4s.

    When `split=None` (default), automatically splits into 4K-safe (<=4096x2160) MP4s
    when needed (e.g. 6 x 1920x1080 cameras -> two synchronized 3840x2160 4K MP4s).
    Pass `split=1` to force a single file, `split=2` for 2 files, or `per_camera=True`
    for one full-resolution MP4 per camera.
    """
    src_path = Path(mcap_path)
    out_base = Path(output_path)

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

    groups = _plan_video_groups(
        cam_topics=cam_topics,
        tile_width=tile_width,
        tile_height=tile_height,
        cols=cols,
        split=split,
        per_camera=per_camera,
    )

    # Scale HUD typography cleanly for 1080p/4K vs smaller tiles
    scale = max(1.0, tile_width / 960.0)
    font_title = _load_font(int(round(16 * scale)))
    font_hud = _load_font(int(round(18 * scale)))
    font_hud_hdr = _load_font(int(round(17 * scale)))
    label_bar_h = int(round(30 * scale))
    hud_line_h = int(round(25 * scale))
    hud_pad_x = int(round(16 * scale))
    hud_pad_y = int(round(12 * scale))

    step_ns = int(1_000_000_000 / max(1.0, fps))
    duration_s = max(0.0, (end_ns - start_ns) / 1e9)
    total_out_frames = max(1, int(math.ceil((end_ns - start_ns) / step_ns)) + 1)

    parts: list[_OutputPart] = []
    try:
        for idx, (grp_topics, g_cols, g_rows) in enumerate(groups, start=1):
            if len(groups) == 1:
                part_path = out_base
            elif per_camera:
                cam_slug = _sanitize_topic_stem(grp_topics[0])
                part_path = out_base.with_name(f"{out_base.stem}_{cam_slug}{out_base.suffix}")
            else:
                part_path = out_base.with_name(f"{out_base.stem}_part{idx}{out_base.suffix}")

            c_w = g_cols * tile_width
            c_h = g_rows * tile_height
            c_w += c_w % 2
            c_h += c_h % 2
            container, stream = _open_mp4_encoder(part_path, c_w, c_h, fps)
            parts.append(
                _OutputPart(
                    path=part_path,
                    cam_topics=grp_topics,
                    grid_cols=g_cols,
                    grid_rows=g_rows,
                    canvas_w=c_w,
                    canvas_h=c_h,
                    container=container,
                    stream=stream,
                )
            )

        with src_path.open("rb") as f:
            reader = make_reader(f)
            msg_iter = reader.iter_messages()
            pending = next(msg_iter, None)

            latest_tiles: dict[str, Image.Image] = {}
            latest_raw_jpeg: dict[str, bytes] = {}
            dirty_cams: set[str] = set()
            ros2_latest: dict[str, tuple[str, int | None]] = {
                t: ("(waiting...)", None) for t in sorted(ros2_topics)
            }
            ros2_counts: dict[str, int] = {t: 0 for t in ros2_topics}

            placeholder = Image.new("RGB", (tile_width, tile_height), (15, 20, 30))
            p_draw = ImageDraw.Draw(placeholder)
            p_draw.text(
                (24, tile_height // 2 - 10),
                "Waiting for frame...",
                fill=(100, 116, 139),
                font=font_title,
            )

            frames_encoded = 0
            for frame_idx in range(total_out_frames):
                t_cur_ns = start_ns + frame_idx * step_ns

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
                        txt, hdr_ns = format_ros2_message(
                            sname, msg.data, ros2_counts[topic]
                        )
                        msg_ts_ns = hdr_ns if hdr_ns is not None else int(msg.log_time)
                        ros2_latest[topic] = (txt, msg_ts_ns)
                    pending = next(msg_iter, None)

                for topic in dirty_cams:
                    try:
                        latest_tiles[topic] = _decode_tile(
                            latest_raw_jpeg[topic], tile_width, tile_height
                        )
                    except Exception:
                        logger.debug("Failed decoding JPEG tile for %s", topic)
                dirty_cams.clear()

                # Build shared UTC + ROS 2 HUD lines for this timestamp
                elapsed_s = (t_cur_ns - start_ns) / 1e9
                time_line = (
                    f"{_fmt_utc_full(t_cur_ns)}   |   "
                    f"+{elapsed_s:06.2f}s / {duration_s:06.2f}s  "
                    f"(frame {frame_idx + 1}/{total_out_frames})"
                )
                hud_lines: list[tuple[str, tuple[int, int, int, int]]] = [
                    (time_line, (56, 189, 248, 255))
                ]
                for topic in sorted(ros2_topics):
                    msg_txt, msg_ts_ns = ros2_latest[topic]
                    if msg_ts_ns is not None:
                        age_ms = (t_cur_ns - msg_ts_ns) / 1e6
                        ts_str = _fmt_utc_hms(msg_ts_ns)
                        line = f"{topic} [{ts_str} | dt={age_ms:+.0f}ms]: {msg_txt}"
                    else:
                        line = f"{topic}: {msg_txt}"
                    hud_lines.append((line, (226, 232, 240, 255)))

                # Render & mux into each output part in lockstep
                for part in parts:
                    canvas = Image.new("RGBA", (part.canvas_w, part.canvas_h), (8, 12, 20, 255))
                    for t_idx, topic in enumerate(part.cam_topics):
                        r = t_idx // part.grid_cols
                        c = t_idx % part.grid_cols
                        x0 = c * tile_width
                        y0 = r * tile_height
                        tile = latest_tiles.get(topic, placeholder)
                        canvas.paste(tile, (x0, y0))

                        if show_tile_labels:
                            overlay = Image.new("RGBA", (tile_width, label_bar_h), (0, 0, 0, 150))
                            canvas.alpha_composite(overlay, (x0, y0))
                            draw_lbl = ImageDraw.Draw(canvas)
                            draw_lbl.text(
                                (x0 + 12, y0 + max(4, (label_bar_h - 18) // 2)),
                                topic,
                                fill=(226, 232, 240, 255),
                                font=font_title,
                            )

                    grid_draw = ImageDraw.Draw(canvas)
                    for c in range(1, part.grid_cols):
                        gx = c * tile_width
                        grid_draw.line(
                            [(gx, 0), (gx, part.canvas_h)], fill=(38, 50, 69, 255), width=2
                        )
                    for r in range(1, part.grid_rows):
                        gy = r * tile_height
                        grid_draw.line(
                            [(0, gy), (part.canvas_w, gy)], fill=(38, 50, 69, 255), width=2
                        )

                    max_text_w = 0
                    measure = ImageDraw.Draw(canvas)
                    for text, _color in hud_lines:
                        bbox = measure.textbbox((0, 0), text, font=font_hud)
                        max_text_w = max(max_text_w, int(bbox[2] - bbox[0]))

                    box_w = min(part.canvas_w - 28, max(420, max_text_w + hud_pad_x * 2))
                    box_h = hud_pad_y * 2 + len(hud_lines) * hud_line_h
                    box_x = 16
                    box_y = part.canvas_h - box_h - 16

                    hud_bg = Image.new("RGBA", (box_w, box_h), (10, 15, 28, 205))
                    hud_draw = ImageDraw.Draw(hud_bg)
                    hud_draw.rectangle(
                        [(0, 0), (box_w - 1, box_h - 1)],
                        outline=(56, 189, 248, 180),
                        width=2,
                    )
                    for i, (text, color) in enumerate(hud_lines):
                        fnt = font_hud_hdr if i == 0 else font_hud
                        hud_draw.text(
                            (hud_pad_x, hud_pad_y + i * hud_line_h),
                            text,
                            fill=color,
                            font=fnt,
                        )
                    canvas.alpha_composite(hud_bg, (box_x, box_y))

                    rgb_frame = av.VideoFrame.from_image(canvas.convert("RGB"))
                    rgb_frame.pts = frame_idx
                    for packet in part.stream.encode(rgb_frame):
                        part.container.mux(packet)

                frames_encoded += 1
                if on_progress is not None:
                    on_progress(frames_encoded, total_out_frames)

            for part in parts:
                for packet in part.stream.encode():
                    part.container.mux(packet)
    finally:
        for part in parts:
            part.container.close()

    outputs_meta = [
        {
            "path": str(p.path),
            "width": p.canvas_w,
            "height": p.canvas_h,
            "cameras": p.cam_topics,
        }
        for p in parts
    ]
    return {
        "output_path": str(parts[0].path),
        "outputs": outputs_meta,
        "width": parts[0].canvas_w,
        "height": parts[0].canvas_h,
        "fps": fps,
        "frames_encoded": frames_encoded,
        "duration_s": round(duration_s, 3),
        "camera_topics": cam_topics,
        "ros2_topics": sorted(ros2_topics.keys()),
    }

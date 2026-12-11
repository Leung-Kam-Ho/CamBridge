"""Parallel multi-camera + ROS 2 HUD MP4 exporter.

Supports full-resolution 1920x1080 tiles with automatic 4K-safe splitting (e.g.
6 x 1080p cameras -> two synchronized 3840x2160 4K UHD MP4s of 3 cameras each),
single-file export, or per-camera 1080p MP4 export.

Parallelizes rendering across multiple worker processes by splitting the MCAP
timeline into indexed time chunks, encoding each chunk independently (using
hardware `h264_videotoolbox` on macOS or `libx264` on Linux), and losslessly
concatenating the H.264 packets without re-encoding.
"""

from __future__ import annotations

import functools
import io
import logging
import math
import multiprocessing
import os
import re
import shutil
import struct
import sys
import tempfile
import threading
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor, as_completed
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
_LOOKBACK_NS = 2_000_000_000  # Prime latest frames/ROS 2 state 2s before each chunk boundary


_CDR_PRIMITIVES: dict[str, tuple[str, int]] = {
    "bool": ("?", 1),
    "byte": ("B", 1),
    "char": ("B", 1),
    "octet": ("B", 1),
    "int8": ("b", 1),
    "uint8": ("B", 1),
    "int16": ("h", 2),
    "uint16": ("H", 2),
    "int32": ("i", 4),
    "uint32": ("I", 4),
    "int64": ("q", 8),
    "uint64": ("Q", 8),
    "float32": ("f", 4),
    "float64": ("d", 8),
}

_STD_SCALAR_SCHEMAS: dict[str, str] = {
    "std_msgs/Bool": "bool",
    "std_msgs/Byte": "byte",
    "std_msgs/Char": "char",
    "std_msgs/Int8": "int8",
    "std_msgs/Int16": "int16",
    "std_msgs/Int32": "int32",
    "std_msgs/Int64": "int64",
    "std_msgs/UInt8": "uint8",
    "std_msgs/UInt16": "uint16",
    "std_msgs/UInt32": "uint32",
    "std_msgs/UInt64": "uint64",
    "std_msgs/Float32": "float32",
    "std_msgs/Float64": "float64",
}

_STD_MULTIARRAY_SCHEMAS: dict[str, str] = {
    "std_msgs/ByteMultiArray": "byte",
    "std_msgs/Int8MultiArray": "int8",
    "std_msgs/Int16MultiArray": "int16",
    "std_msgs/Int32MultiArray": "int32",
    "std_msgs/Int64MultiArray": "int64",
    "std_msgs/UInt8MultiArray": "uint8",
    "std_msgs/UInt16MultiArray": "uint16",
    "std_msgs/UInt32MultiArray": "uint32",
    "std_msgs/UInt64MultiArray": "uint64",
    "std_msgs/Float32MultiArray": "float32",
    "std_msgs/Float64MultiArray": "float64",
}

_TYPE_SPEC_RE = re.compile(r"^([A-Za-z0-9_/]+)(?:<=\d+)?(?:\[(<=)?(\d*)\])?$")
_CONST_ASSIGN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\s*=")
_SECTION_SEP_RE = re.compile(r"^={3,}\s*$")


class _CDRReader:
    """Minimal OMG CDR v1 reader for standard and schema-described ROS 2 messages."""

    def __init__(self, raw: bytes) -> None:
        if len(raw) < 4 or raw[:2] not in (b"\x00\x01", b"\x00\x00"):
            raise ValueError("Unsupported CDR header")
        self._endian = "<" if raw[:2] == b"\x00\x01" else ">"
        self._buf = memoryview(raw)[4:]
        self._pos = 0

    def _align(self, n: int) -> None:
        if n <= 1:
            return
        rem = self._pos % n
        if rem:
            self._pos += n - rem

    def read_primitive(self, type_name: str) -> Any:
        fmt_ch, size = _CDR_PRIMITIVES[type_name]
        self._align(size)
        (v,) = struct.unpack_from(f"{self._endian}{fmt_ch}", self._buf, self._pos)
        self._pos += size
        return v

    def read_primitive_fixed(self, type_name: str, count: int) -> list[Any]:
        if count == 0:
            return []
        fmt_ch, size = _CDR_PRIMITIVES[type_name]
        self._align(size)
        vals = list(struct.unpack_from(f"{self._endian}{count}{fmt_ch}", self._buf, self._pos))
        self._pos += size * count
        return vals

    def read_primitive_seq(self, type_name: str) -> list[Any]:
        count = self.read_u32()
        return self.read_primitive_fixed(type_name, count)

    def read_u32(self) -> int:
        return int(self.read_primitive("uint32"))

    def read_i32(self) -> int:
        return int(self.read_primitive("int32"))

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
        return [float(v) for v in self.read_primitive_seq("float64")]

    def read_f64_fixed(self, count: int) -> list[float]:
        return [float(v) for v in self.read_primitive_fixed("float64", count)]


def _short_type_key(name: str) -> str:
    """Normalize 'pkg/msg/Type' and 'pkg/Type' to 'pkg/Type'."""
    parts = [p for p in name.strip().split("/") if p]
    if len(parts) == 3 and parts[1] == "msg":
        return f"{parts[0]}/{parts[2]}"
    return "/".join(parts)


def _strip_msg_comment(line: str) -> str:
    in_quote: str | None = None
    for i, ch in enumerate(line):
        if in_quote is not None:
            if ch == in_quote:
                in_quote = None
        elif ch in ("'", '"'):
            in_quote = ch
        elif ch == "#":
            return line[:i]
    return line


def _fmt_float(val: float) -> str:
    if not math.isfinite(val):
        return str(val)
    if val == 0.0:
        return "0"
    if 1e-3 <= abs(val) < 1e7:
        return f"{val:.3f}".rstrip("0").rstrip(".")
    return f"{val:.4g}"


def _fmt_value(val: Any, max_items: int = 6) -> str:
    if isinstance(val, bool):
        return "True" if val else "False"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        return _fmt_float(val)
    if isinstance(val, str):
        return val if len(val) <= 32 else val[:29] + "..."
    if isinstance(val, list):
        shown = [_fmt_value(x, max_items=3) for x in val[:max_items]]
        if len(val) > max_items:
            shown.append(f"...+{len(val) - max_items}")
        return "[" + ",".join(shown) + "]"
    if isinstance(val, dict):
        parts = [f"{k}={_fmt_value(v, max_items=3)}" for k, v in val.items()]
        return "{" + " ".join(parts) + "}"
    return str(val)


@functools.lru_cache(maxsize=64)
def _parse_ros2msg_schema(
    schema_name: str, schema_data: bytes
) -> tuple[str, dict[str, list[tuple[str, str, int, str]]]]:
    """Parse an MCAP ros2msg schema blob into {type_key: [(base_type, kind, fixed_len, name)]}."""
    root_key = _short_type_key(schema_name)
    defs: dict[str, list[tuple[str, str, int, str]]] = {
        "builtin_interfaces/Time": [
            ("int32", "scalar", 0, "sec"),
            ("uint32", "scalar", 0, "nanosec"),
        ],
        "builtin_interfaces/Duration": [
            ("int32", "scalar", 0, "sec"),
            ("uint32", "scalar", 0, "nanosec"),
        ],
        "std_msgs/Header": [
            ("builtin_interfaces/Time", "scalar", 0, "stamp"),
            ("string", "scalar", 0, "frame_id"),
        ],
    }

    text = schema_data.decode("utf-8", errors="replace")
    blocks: list[list[str]] = [[]]
    for raw_line in text.splitlines():
        if _SECTION_SEP_RE.match(raw_line.strip()):
            blocks.append([])
        else:
            blocks[-1].append(raw_line)

    for idx, lines in enumerate(blocks):
        current_key = root_key if idx == 0 else ""
        fields: list[tuple[str, str, int, str]] = []
        for raw_line in lines:
            stripped = _strip_msg_comment(raw_line).strip()
            if not stripped:
                continue
            if idx > 0 and not current_key and stripped.startswith("MSG:"):
                current_key = _short_type_key(stripped[4:].strip())
                continue
            parts = stripped.split(None, 1)
            if len(parts) < 2:
                continue
            type_spec, rest = parts[0], parts[1].strip()
            if _CONST_ASSIGN_RE.match(rest):
                continue
            field_name = rest.split()[0]
            m = _TYPE_SPEC_RE.match(type_spec)
            if not m:
                continue
            raw_base, bounded_seq, arr_len = m.group(1), m.group(2), m.group(3)
            if arr_len is None:
                kind, fixed_len = "scalar", 0
            elif bounded_seq or arr_len == "":
                kind, fixed_len = "seq", 0
            else:
                kind, fixed_len = "fixed", int(arr_len)

            current_pkg = current_key.split("/")[0] if "/" in current_key else ""
            if raw_base in _CDR_PRIMITIVES or raw_base == "string":
                base_type = raw_base
            elif raw_base == "Header":
                base_type = "std_msgs/Header"
            elif raw_base == "time":
                base_type = "builtin_interfaces/Time"
            elif raw_base == "duration":
                base_type = "builtin_interfaces/Duration"
            elif "/" in raw_base:
                base_type = _short_type_key(raw_base)
            else:
                base_type = f"{current_pkg}/{raw_base}" if current_pkg else raw_base
            fields.append((base_type, kind, fixed_len, field_name))

        if current_key:
            defs[current_key] = fields

    return root_key, defs


def _read_schema_type(
    r: _CDRReader,
    type_key: str,
    defs: dict[str, list[tuple[str, str, int, str]]],
    depth: int = 0,
) -> dict[str, Any]:
    if depth > 8 or type_key not in defs:
        raise ValueError(f"Unknown or overly nested ROS 2 type: {type_key}")
    result: dict[str, Any] = {}
    for base_type, kind, fixed_len, field_name in defs[type_key]:
        if base_type in _CDR_PRIMITIVES:
            if kind == "scalar":
                result[field_name] = r.read_primitive(base_type)
            elif kind == "seq":
                result[field_name] = r.read_primitive_seq(base_type)
            else:
                result[field_name] = r.read_primitive_fixed(base_type, fixed_len)
        elif base_type == "string":
            if kind == "scalar":
                result[field_name] = r.read_string()
            elif kind == "seq":
                result[field_name] = r.read_string_seq()
            else:
                result[field_name] = [r.read_string() for _ in range(fixed_len)]
        else:
            if kind == "scalar":
                result[field_name] = _read_schema_type(r, base_type, defs, depth + 1)
            elif kind == "seq":
                count = r.read_u32()
                result[field_name] = [
                    _read_schema_type(r, base_type, defs, depth + 1) for _ in range(count)
                ]
            else:
                result[field_name] = [
                    _read_schema_type(r, base_type, defs, depth + 1) for _ in range(fixed_len)
                ]
    return result


def _fmt_utc_full(wall_ns: int) -> str:
    dt = datetime.fromtimestamp(wall_ns / 1e9, tz=UTC)
    return dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{dt.microsecond // 1000:03d} UTC"


def _fmt_utc_hms(wall_ns: int) -> str:
    dt = datetime.fromtimestamp(wall_ns / 1e9, tz=UTC)
    return dt.strftime("%H:%M:%S.") + f"{dt.microsecond // 1000:03d}"


def format_ros2_message(
    schema_name: str,
    data: bytes,
    msg_count: int,
    schema_data: bytes = b"",
    schema_encoding: str = "",
) -> tuple[str, int | None]:
    """Decode ROS 2 CDR messages into (human_text, header_stamp_ns_or_None).

    Supports common standard/robotics types directly and falls back to generic
    ros2msg schema-driven CDR decoding when MCAP `schema_data` is provided.
    """
    norm = _short_type_key(schema_name)
    try:
        r = _CDRReader(data)
        if norm == "sensor_msgs/JointState":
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

        if norm == "sensor_msgs/Imu":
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

        if norm == "geometry_msgs/Twist":
            lin = r.read_f64_fixed(3)
            ang = r.read_f64_fixed(3)
            text = (
                f"lin=({lin[0]:+.2f},{lin[1]:+.2f},{lin[2]:+.2f}) "
                f"ang=({ang[0]:+.2f},{ang[1]:+.2f},{ang[2]:+.2f})"
            )
            return text, None

        if norm == "geometry_msgs/TwistStamped":
            sec, nsec, _fid = r.read_header()
            hdr_ns = (sec * 1_000_000_000 + nsec) if (sec > 0 or nsec > 0) else None
            lin = r.read_f64_fixed(3)
            ang = r.read_f64_fixed(3)
            text = (
                f"lin=({lin[0]:+.2f},{lin[1]:+.2f},{lin[2]:+.2f}) "
                f"ang=({ang[0]:+.2f},{ang[1]:+.2f},{ang[2]:+.2f})"
            )
            return text, hdr_ns

        if norm in ("geometry_msgs/Point", "geometry_msgs/Vector3"):
            v = r.read_f64_fixed(3)
            return f"({v[0]:+.3f}, {v[1]:+.3f}, {v[2]:+.3f})", None

        if norm in ("geometry_msgs/PointStamped", "geometry_msgs/Vector3Stamped"):
            sec, nsec, _fid = r.read_header()
            hdr_ns = (sec * 1_000_000_000 + nsec) if (sec > 0 or nsec > 0) else None
            v = r.read_f64_fixed(3)
            return f"({v[0]:+.3f}, {v[1]:+.3f}, {v[2]:+.3f})", hdr_ns

        if norm == "geometry_msgs/Pose":
            p = r.read_f64_fixed(3)
            q = r.read_f64_fixed(4)
            return (
                f"pos=({p[0]:+.2f},{p[1]:+.2f},{p[2]:+.2f}) "
                f"q=({q[0]:+.2f},{q[1]:+.2f},{q[2]:+.2f},{q[3]:+.2f})"
            ), None

        if norm == "geometry_msgs/PoseStamped":
            sec, nsec, _fid = r.read_header()
            hdr_ns = (sec * 1_000_000_000 + nsec) if (sec > 0 or nsec > 0) else None
            p = r.read_f64_fixed(3)
            q = r.read_f64_fixed(4)
            return (
                f"pos=({p[0]:+.2f},{p[1]:+.2f},{p[2]:+.2f}) "
                f"q=({q[0]:+.2f},{q[1]:+.2f},{q[2]:+.2f},{q[3]:+.2f})"
            ), hdr_ns

        if norm == "std_msgs/String":
            txt = r.read_string()
            return (txt if len(txt) <= 90 else txt[:87] + "..."), None

        if norm == "std_msgs/Empty":
            return f"Empty (#{msg_count})", None

        if norm == "std_msgs/Header":
            sec, nsec, fid = r.read_header()
            hdr_ns = (sec * 1_000_000_000 + nsec) if (sec > 0 or nsec > 0) else None
            return f"frame={fid or '-'}", hdr_ns

        if norm in _STD_SCALAR_SCHEMAS:
            val = r.read_primitive(_STD_SCALAR_SCHEMAS[norm])
            return _fmt_value(val), None

        if norm in _STD_MULTIARRAY_SCHEMAS:
            dim_count = r.read_u32()
            for _ in range(dim_count):
                _ = r.read_string()
                _ = r.read_u32()
                _ = r.read_u32()
            _ = r.read_u32()  # data_offset
            vals = r.read_primitive_seq(_STD_MULTIARRAY_SCHEMAS[norm])
            return _fmt_value(vals, max_items=8), None

        if schema_data and schema_encoding in ("", "ros2msg"):
            root_key, defs = _parse_ros2msg_schema(schema_name, schema_data)
            if defs.get(root_key):
                decoded = _read_schema_type(r, root_key, defs)
                hdr_ns: int | None = None
                hdr_obj = decoded.get("header")
                if isinstance(hdr_obj, dict) and isinstance(hdr_obj.get("stamp"), dict):
                    sec = int(hdr_obj["stamp"].get("sec", 0))
                    nsec = int(hdr_obj["stamp"].get("nanosec", 0))
                    if sec > 0 or nsec > 0:
                        hdr_ns = sec * 1_000_000_000 + nsec
                items = [(k, v) for k, v in decoded.items() if k != "header"]
                if len(items) == 1 and items[0][0] == "data":
                    text = _fmt_value(items[0][1], max_items=8)
                else:
                    text = "  ".join(f"{k}={_fmt_value(v)}" for k, v in items)
                if len(text) > 120:
                    text = text[:117] + "..."
                if text:
                    return text, hdr_ns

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


def _blend_rgba_onto_rgb(canvas: Image.Image, overlay: Image.Image, xy: tuple[int, int]) -> None:
    """Alpha-composite a small RGBA overlay onto an RGB canvas without full-frame RGBA copies."""
    x, y = xy
    w, h = overlay.size
    patch = canvas.crop((x, y, x + w, y + h)).convert("RGBA")
    blended = Image.alpha_composite(patch, overlay).convert("RGB")
    canvas.paste(blended, (x, y))


def _decode_tile(
    jpeg_bytes: bytes,
    tile_w: int,
    tile_h: int,
    label_overlay: Image.Image | None = None,
) -> Image.Image:
    """Decode JPEG bytes, fit into (tile_w, tile_h) RGB, and stamp pre-rendered label bar."""
    src = Image.open(io.BytesIO(jpeg_bytes)).convert("RGB")
    if src.size != (tile_w, tile_h):
        src.thumbnail((tile_w, tile_h), Image.Resampling.BILINEAR)
        canvas = Image.new("RGB", (tile_w, tile_h), (12, 16, 24))
        ox = (tile_w - src.width) // 2
        oy = (tile_h - src.height) // 2
        canvas.paste(src, (ox, oy))
        tile = canvas
    else:
        tile = src
    if label_overlay is not None:
        _blend_rgba_onto_rgb(tile, label_overlay, (0, 0))
    return tile


_QUALITY_PRESETS = ("standard", "high", "lossless")


def _open_mp4_encoder(
    output_path: Path,
    width: int,
    height: int,
    fps: float,
    faststart: bool = True,
    quality: str = "standard",
) -> tuple[Any, Any]:
    """Open an H.264 MP4 container with hardware acceleration on macOS when available."""
    quality_norm = quality.strip().lower()
    if quality_norm not in _QUALITY_PRESETS:
        raise ValueError(
            f"Unsupported quality preset '{quality}'. Choose from: {', '.join(_QUALITY_PRESETS)}."
        )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    options = {"movflags": "faststart"} if faststart else {}
    container = av.open(str(output_path), mode="w", options=options)
    fps_int = max(1, int(round(fps)))

    enc_w = width + (width % 2)
    enc_h = height + (height % 2)

    if quality_norm == "lossless":
        candidates: tuple[tuple[str, str], ...] = (
            ("libx264rgb", "rgb24"),
            ("libx264", "yuv444p"),
            ("libx264", "yuv420p"),
        )
    elif sys.platform == "darwin":
        candidates = (
            ("h264_videotoolbox", "yuv420p"),
            ("libx264", "yuv420p"),
            ("mpeg4", "yuv420p"),
        )
    else:
        candidates = (
            ("libx264", "yuv420p"),
            ("mpeg4", "yuv420p"),
        )

    stream: Any = None
    for codec_name, pix_fmt in candidates:
        try:
            s = container.add_stream(codec_name, rate=fps_int)
            s.width = enc_w
            s.height = enc_h
            s.pix_fmt = pix_fmt
            s.time_base = Fraction(1, fps_int)
            if quality_norm == "lossless":
                s.options = {"preset": "ultrafast", "crf": "0"}
            elif codec_name == "libx264":
                crf = "14" if quality_norm == "high" else "20"
                s.options = {"preset": "veryfast", "crf": crf}
            elif codec_name == "h264_videotoolbox":
                pixels = enc_w * enc_h
                if quality_norm == "high":
                    tile_equiv = max(1.0, pixels / (1920 * 1080))
                    s.bit_rate = max(16_000_000, int(round(tile_equiv * 12_000_000)))
                else:
                    s.bit_rate = 24_000_000 if pixels >= 3840 * 2160 else 12_000_000
                s.options = {"allow_sw": "1"}
            stream = s
            break
        except Exception:
            continue
    if stream is None:
        container.close()
        raise RuntimeError(
            f"Could not initialize an MP4 video stream encoder in PyAV (quality={quality_norm})."
        )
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
        max_cols_4k = max(1, _MAX_H264_WIDTH // tile_width)
        max_rows_4k = max(1, _MAX_H264_HEIGHT // tile_height)
        max_per_4k = max(1, max_cols_4k * max_rows_4k)
        num_parts = max(1, math.ceil(n / max_per_4k))
    else:
        num_parts = max(1, min(split, n))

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
            max_cols_4k = max(1, _MAX_H264_WIDTH // tile_width)
            natural_cols = (
                min(3, len(chunk)) if len(chunk) <= 6 else math.ceil(math.sqrt(len(chunk)))
            )
            g_cols = min(natural_cols, max_cols_4k)
        g_cols = max(1, g_cols)
        g_rows = math.ceil(len(chunk) / g_cols)
        groups.append((chunk, g_cols, g_rows))
    return groups


def _sanitize_topic_stem(topic: str) -> str:
    clean = topic.strip("/").replace("/", "_")
    return clean or "camera"


@dataclass
class _ChunkJob:
    mcap_path: str
    out_chunk_path: str
    part_index: int
    chunk_index: int
    cam_topics: list[str]
    ros2_topics: dict[str, str]
    grid_cols: int
    grid_rows: int
    tile_width: int
    tile_height: int
    canvas_w: int
    canvas_h: int
    fps: float
    global_start_ns: int
    duration_s: float
    total_out_frames: int
    frame_start: int
    frame_end: int  # exclusive
    show_tile_labels: bool
    faststart: bool = False
    quality: str = "standard"


def _render_chunk_worker(job: _ChunkJob, progress_queue: Any = None) -> tuple[int, int, str, int]:
    """Render a contiguous [frame_start, frame_end) slice for one video part into an MP4."""
    scale = max(1.0, job.tile_width / 960.0)
    font_title = _load_font(int(round(16 * scale)))
    font_hud = _load_font(int(round(18 * scale)))
    font_hud_hdr = _load_font(int(round(17 * scale)))
    label_bar_h = int(round(30 * scale))
    hud_line_h = int(round(25 * scale))
    hud_pad_x = int(round(16 * scale))
    hud_pad_y = int(round(12 * scale))

    label_overlays: dict[str, Image.Image | None] = {}
    for topic in job.cam_topics:
        if job.show_tile_labels:
            ov = Image.new("RGBA", (job.tile_width, label_bar_h), (0, 0, 0, 155))
            d = ImageDraw.Draw(ov)
            d.text(
                (12, max(4, (label_bar_h - 18) // 2)),
                topic,
                fill=(226, 232, 240, 255),
                font=font_title,
            )
            label_overlays[topic] = ov
        else:
            label_overlays[topic] = None

    step_ns = int(1_000_000_000 / max(1.0, job.fps))
    chunk_start_ns = job.global_start_ns + job.frame_start * step_ns
    chunk_end_ns = job.global_start_ns + (job.frame_end - 1) * step_ns
    seek_start_ns = max(job.global_start_ns, chunk_start_ns - _LOOKBACK_NS)

    topics_filter = list(job.cam_topics) + list(job.ros2_topics.keys())
    sorted_ros2 = sorted(job.ros2_topics.keys())

    placeholder = Image.new("RGB", (job.tile_width, job.tile_height), (15, 20, 30))
    p_draw = ImageDraw.Draw(placeholder)
    p_draw.text(
        (24, job.tile_height // 2 - 10),
        "Waiting for frame...",
        fill=(100, 116, 139),
        font=font_title,
    )

    container, stream = _open_mp4_encoder(
        Path(job.out_chunk_path),
        job.canvas_w,
        job.canvas_h,
        job.fps,
        faststart=job.faststart,
        quality=job.quality,
    )
    frames_done = 0
    unflushed_progress = 0
    try:
        with Path(job.mcap_path).open("rb") as f:
            reader = make_reader(f)
            msg_iter = reader.iter_messages(
                topics=topics_filter,
                starting_at=seek_start_ns,
                ending_at=chunk_end_ns,
            )
            pending = next(msg_iter, None)

            latest_tiles: dict[str, Image.Image] = {}
            latest_raw_jpeg: dict[str, bytes] = {}
            dirty_cams: set[str] = set()
            ros2_latest: dict[str, tuple[str, int | None]] = {
                t: ("(waiting...)", None) for t in sorted_ros2
            }
            ros2_counts: dict[str, int] = {t: 0 for t in sorted_ros2}

            canvas = Image.new("RGB", (job.canvas_w, job.canvas_h), (8, 12, 20))
            measure = ImageDraw.Draw(canvas)

            for local_idx, frame_idx in enumerate(range(job.frame_start, job.frame_end)):
                t_cur_ns = job.global_start_ns + frame_idx * step_ns

                while pending is not None and pending[2].log_time <= t_cur_ns:
                    schema, channel, msg = pending
                    sname = schema.name if schema is not None else ""
                    sdata = schema.data if schema is not None else b""
                    senc = schema.encoding if schema is not None else ""
                    topic = channel.topic
                    if sname == ROS2_COMPRESSED_IMAGE_SCHEMA_NAME:
                        try:
                            dec = decode_compressed_image_cdr(msg.data)
                            if dec.format.lower() in ("jpeg", "jpg", "mjpeg"):
                                latest_raw_jpeg[topic] = dec.data
                                dirty_cams.add(topic)
                        except Exception:
                            pass
                    elif topic in job.ros2_topics:
                        ros2_counts[topic] = ros2_counts.get(topic, 0) + 1
                        txt, hdr_ns = format_ros2_message(
                            sname,
                            msg.data,
                            ros2_counts[topic],
                            schema_data=sdata,
                            schema_encoding=senc,
                        )
                        msg_ts_ns = hdr_ns if hdr_ns is not None else int(msg.log_time)
                        ros2_latest[topic] = (txt, msg_ts_ns)
                    pending = next(msg_iter, None)

                for topic in dirty_cams:
                    try:
                        latest_tiles[topic] = _decode_tile(
                            latest_raw_jpeg[topic],
                            job.tile_width,
                            job.tile_height,
                            label_overlay=label_overlays[topic],
                        )
                    except Exception:
                        pass
                dirty_cams.clear()

                # Paste tiles onto reusable RGB canvas (zero full-canvas RGBA copy!)
                for t_idx, topic in enumerate(job.cam_topics):
                    r = t_idx // job.grid_cols
                    c = t_idx % job.grid_cols
                    x0 = c * job.tile_width
                    y0 = r * job.tile_height
                    canvas.paste(latest_tiles.get(topic, placeholder), (x0, y0))

                grid_draw = ImageDraw.Draw(canvas)
                for c in range(1, job.grid_cols):
                    gx = c * job.tile_width
                    grid_draw.line([(gx, 0), (gx, job.canvas_h)], fill=(38, 50, 69), width=2)
                for r in range(1, job.grid_rows):
                    gy = r * job.tile_height
                    grid_draw.line([(0, gy), (job.canvas_w, gy)], fill=(38, 50, 69), width=2)

                # Bottom-left UTC + ROS 2 HUD blended only over the small HUD region
                elapsed_s = (t_cur_ns - job.global_start_ns) / 1e9
                time_line = (
                    f"{_fmt_utc_full(t_cur_ns)}   |   "
                    f"+{elapsed_s:06.2f}s / {job.duration_s:06.2f}s  "
                    f"(frame {frame_idx + 1}/{job.total_out_frames})"
                )
                hud_lines: list[tuple[str, tuple[int, int, int, int]]] = [
                    (time_line, (56, 189, 248, 255))
                ]
                for topic in sorted_ros2:
                    msg_txt, msg_ts_ns = ros2_latest[topic]
                    if msg_ts_ns is not None:
                        ts_str = _fmt_utc_hms(msg_ts_ns)
                        line = f"{topic} [{ts_str}]: {msg_txt}"
                    else:
                        line = f"{topic}: {msg_txt}"
                    hud_lines.append((line, (226, 232, 240, 255)))

                max_text_w = 0
                for text, _color in hud_lines:
                    bbox = measure.textbbox((0, 0), text, font=font_hud)
                    max_text_w = max(max_text_w, int(bbox[2] - bbox[0]))

                box_w = min(job.canvas_w - 28, max(420, max_text_w + hud_pad_x * 2))
                box_h = hud_pad_y * 2 + len(hud_lines) * hud_line_h
                box_x = 16
                box_y = job.canvas_h - box_h - 16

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
                _blend_rgba_onto_rgb(canvas, hud_bg, (box_x, box_y))

                rgb_frame = av.VideoFrame.from_image(canvas)
                rgb_frame.pts = local_idx
                for packet in stream.encode(rgb_frame):
                    container.mux(packet)

                frames_done += 1
                unflushed_progress += 1
                if progress_queue is not None and unflushed_progress >= 8:
                    progress_queue.put(unflushed_progress)
                    unflushed_progress = 0

            for packet in stream.encode():
                container.mux(packet)
    finally:
        container.close()
        if progress_queue is not None and unflushed_progress > 0:
            progress_queue.put(unflushed_progress)

    return job.part_index, job.chunk_index, job.out_chunk_path, frames_done


def _concat_mp4_chunks(chunk_paths: list[Path], output_path: Path, fps: float) -> None:
    """Losslessly concatenate encoded H.264 MP4 chunks into one MP4 (zero re-encoding)."""
    if len(chunk_paths) == 1:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(chunk_paths[0]), str(output_path))
        return

    output_path.parent.mkdir(parents=True, exist_ok=True)
    fps_int = max(1, int(round(fps)))
    with av.open(str(output_path), mode="w", options={"movflags": "faststart"}) as out_c:
        out_s: Any = None
        pts_offset = 0
        for cp in chunk_paths:
            with av.open(str(cp), mode="r") as in_c:
                in_s = in_c.streams.video[0]
                if out_s is None:
                    out_s = out_c.add_stream_from_template(in_s)
                dur_step = max(1, int(round(1.0 / (float(in_s.time_base) * fps_int))))
                max_pts = pts_offset
                for pkt in in_c.demux(in_s):
                    if pkt.dts is None:
                        continue
                    pkt.stream = out_s
                    if pkt.pts is not None:
                        pkt.pts += pts_offset
                        if pkt.pts > max_pts:
                            max_pts = pkt.pts
                    pkt.dts += pts_offset
                    out_c.mux(pkt)
                pts_offset = max_pts + dur_step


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
    quality: str = "standard",
    workers: int | None = None,
    temp_dir: str | Path | None = None,
    on_progress: Callable[[int, int], None] | None = None,
) -> dict[str, object]:
    """Render all cameras + bottom-left UTC & ROS 2 HUD from an MCAP into 1 or more MP4s.

    Uses multi-process time-chunk parallelism (`workers` defaults to `min(8, cpu_count)`)
    and lossless packet concatenation for fast multi-core 4K/1080p export.
    """
    quality_norm = quality.strip().lower()
    if quality_norm not in _QUALITY_PRESETS:
        raise ValueError(
            f"Unsupported quality preset '{quality}'. Choose from: {', '.join(_QUALITY_PRESETS)}."
        )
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

    step_ns = int(1_000_000_000 / max(1.0, fps))
    duration_s = max(0.0, (end_ns - start_ns) / 1e9)
    total_out_frames = max(1, int(math.ceil((end_ns - start_ns) / step_ns)) + 1)

    default_workers = min(8, max(1, os.cpu_count() or 1))
    num_workers = max(1, workers if workers is not None else default_workers)
    # Only spawn parallel chunks when there are enough frames to amortize process startup
    if total_out_frames < 45 and len(groups) == 1:
        num_workers = 1

    part_specs: list[tuple[Path, list[str], int, int, int, int]] = []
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
        part_specs.append((part_path, grp_topics, g_cols, g_rows, c_w, c_h))

    total_work_frames = total_out_frames * len(part_specs)
    if on_progress is not None:
        on_progress(0, total_work_frames)

    # Single-worker fast path (no multiprocessing overhead, writes straight to final output)
    if num_workers == 1:
        completed = 0
        for p_idx, (part_path, grp_topics, g_cols, g_rows, c_w, c_h) in enumerate(part_specs):
            job = _ChunkJob(
                mcap_path=str(src_path),
                out_chunk_path=str(part_path),
                part_index=p_idx,
                chunk_index=0,
                cam_topics=grp_topics,
                ros2_topics=ros2_topics,
                grid_cols=g_cols,
                grid_rows=g_rows,
                tile_width=tile_width,
                tile_height=tile_height,
                canvas_w=c_w,
                canvas_h=c_h,
                fps=fps,
                global_start_ns=start_ns,
                duration_s=duration_s,
                total_out_frames=total_out_frames,
                frame_start=0,
                frame_end=total_out_frames,
                show_tile_labels=show_tile_labels,
                faststart=True,
                quality=quality_norm,
            )

            class _DirectQueue:
                def put(self, n: int) -> None:
                    nonlocal completed
                    completed += n
                    if on_progress is not None:
                        on_progress(min(completed, total_work_frames), total_work_frames)

            _render_chunk_worker(job, progress_queue=_DirectQueue())
    else:
        # Multi-process parallel path: divide each output part into balanced time chunks
        chunks_per_part = max(1, math.ceil(num_workers / len(part_specs)))
        # Ensure each chunk has at least 15 frames
        chunks_per_part = min(chunks_per_part, max(1, total_out_frames // 15))

        tmp_parent: str | None = None
        if temp_dir is not None:
            tmp_parent_path = Path(temp_dir)
            tmp_parent_path.mkdir(parents=True, exist_ok=True)
            tmp_parent = str(tmp_parent_path)
        tmp_dir = Path(tempfile.mkdtemp(prefix="cambridge_export_", dir=tmp_parent))
        try:
            jobs: list[_ChunkJob] = []
            part_chunks: dict[int, list[tuple[int, Path]]] = {
                i: [] for i in range(len(part_specs))
            }
            for p_idx, (_part_path, grp_topics, g_cols, g_rows, c_w, c_h) in enumerate(part_specs):
                base_n, rem = divmod(total_out_frames, chunks_per_part)
                cur = 0
                for c_idx in range(chunks_per_part):
                    cnt = base_n + (1 if c_idx < rem else 0)
                    if cnt <= 0:
                        continue
                    chunk_file = tmp_dir / f"part{p_idx}_chunk{c_idx:04d}.mp4"
                    jobs.append(
                        _ChunkJob(
                            mcap_path=str(src_path),
                            out_chunk_path=str(chunk_file),
                            part_index=p_idx,
                            chunk_index=c_idx,
                            cam_topics=grp_topics,
                            ros2_topics=ros2_topics,
                            grid_cols=g_cols,
                            grid_rows=g_rows,
                            tile_width=tile_width,
                            tile_height=tile_height,
                            canvas_w=c_w,
                            canvas_h=c_h,
                            fps=fps,
                            global_start_ns=start_ns,
                            duration_s=duration_s,
                            total_out_frames=total_out_frames,
                            frame_start=cur,
                            frame_end=cur + cnt,
                            show_tile_labels=show_tile_labels,
                            faststart=(chunks_per_part == 1),
                            quality=quality_norm,
                        )
                    )
                    cur += cnt

            mp_ctx = multiprocessing.get_context("spawn")
            with mp_ctx.Manager() as manager:
                prog_q = manager.Queue()
                stop_prog = threading.Event()
                completed = 0

                def _drain_progress() -> None:
                    nonlocal completed
                    while not stop_prog.is_set():
                        try:
                            inc = prog_q.get(timeout=0.1)
                            if inc is None:
                                break
                            completed += int(inc)
                            if on_progress is not None:
                                on_progress(min(completed, total_work_frames), total_work_frames)
                        except Exception:
                            continue

                prog_thread = threading.Thread(target=_drain_progress, daemon=True)
                prog_thread.start()
                try:
                    actual_workers = min(num_workers, len(jobs))
                    with ProcessPoolExecutor(
                        max_workers=actual_workers, mp_context=mp_ctx
                    ) as pool:
                        futs = [pool.submit(_render_chunk_worker, job, prog_q) for job in jobs]
                        for fut in as_completed(futs):
                            p_idx, c_idx, c_path, _done = fut.result()
                            part_chunks[p_idx].append((c_idx, Path(c_path)))
                finally:
                    stop_prog.set()
                    prog_q.put(None)
                    prog_thread.join(timeout=2.0)

            for p_idx, (part_path, *_rest) in enumerate(part_specs):
                ordered = [p for _ci, p in sorted(part_chunks[p_idx], key=lambda x: x[0])]
                _concat_mp4_chunks(ordered, part_path, fps=fps)
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)

    if on_progress is not None:
        on_progress(total_work_frames, total_work_frames)

    outputs_meta = [
        {
            "path": str(p_path),
            "width": c_w,
            "height": c_h,
            "cameras": grp_topics,
        }
        for p_path, grp_topics, _gc, _gr, c_w, c_h in part_specs
    ]
    return {
        "output_path": str(part_specs[0][0]),
        "outputs": outputs_meta,
        "width": part_specs[0][4],
        "height": part_specs[0][5],
        "fps": fps,
        "quality": quality_norm,
        "frames_encoded": total_out_frames,
        "workers": num_workers,
        "duration_s": round(duration_s, 3),
        "camera_topics": cam_topics,
        "ros2_topics": sorted(ros2_topics.keys()),
    }

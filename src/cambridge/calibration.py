"""ROS camera calibration YAML loader and pure-Python CameraInfo CDR serializer."""

from __future__ import annotations

import struct
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

ROS2_CAMERA_INFO_SCHEMA_NAME = "sensor_msgs/msg/CameraInfo"

ROS2_CAMERA_INFO_SCHEMA = """std_msgs/Header header
uint32 height
uint32 width
string distortion_model
float64[] d
float64[9] k
float64[9] r
float64[12] p
uint32 binning_x
uint32 binning_y
sensor_msgs/RegionOfInterest roi
================================================================================
MSG: std_msgs/Header
builtin_interfaces/Time stamp
string frame_id
================================================================================
MSG: builtin_interfaces/Time
int32 sec
uint32 nanosec
================================================================================
MSG: sensor_msgs/RegionOfInterest
uint32 x_offset
uint32 y_offset
uint32 height
uint32 width
bool do_rectify
"""

_CDR_LE_HEADER = b"\x00\x01\x00\x00"


@dataclass(slots=True)
class CameraCalibration:
    """Standard ROS / OpenCV pinhole camera intrinsic calibration parameters."""

    width: int
    height: int
    distortion_model: str
    d: list[float]
    k: list[float]  # 9 elements (3x3 row-major)
    r: list[float]  # 9 elements (3x3 row-major)
    p: list[float]  # 12 elements (3x4 row-major)
    camera_name: str = ""
    binning_x: int = 0
    binning_y: int = 0


def _extract_matrix_data(raw: Any, expected_len: int | None = None) -> list[float]:
    if isinstance(raw, dict) and "data" in raw:
        vals = [float(x) for x in raw["data"]]
    elif isinstance(raw, list):
        vals = [float(x) for x in raw]
    else:
        raise ValueError(f"Expected list or {{data: [...]}} for matrix field, got {type(raw)}")
    if expected_len is not None and len(vals) != expected_len:
        raise ValueError(f"Expected {expected_len} floats, got {len(vals)}")
    return vals


def load_calibration_yaml(path: str | Path) -> CameraCalibration:
    """Load a standard ROS `camera_calibration` / OpenCV YAML file."""
    p = Path(path)
    with p.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}

    width = int(raw["image_width"])
    height = int(raw["image_height"])
    distortion_model = str(raw.get("distortion_model", "plumb_bob"))
    d = _extract_matrix_data(raw.get("distortion_coefficients", raw.get("d", [])))
    k = _extract_matrix_data(raw.get("camera_matrix", raw.get("k")), expected_len=9)
    r = _extract_matrix_data(
        raw.get("rectification_matrix", raw.get("r", [1, 0, 0, 0, 1, 0, 0, 0, 1])),
        expected_len=9,
    )
    p_mat = _extract_matrix_data(raw.get("projection_matrix", raw.get("p")), expected_len=12)
    return CameraCalibration(
        width=width,
        height=height,
        distortion_model=distortion_model,
        d=d,
        k=k,
        r=r,
        p=p_mat,
        camera_name=str(raw.get("camera_name", "")),
        binning_x=int(raw.get("binning_x", 0)),
        binning_y=int(raw.get("binning_y", 0)),
    )


def _pad(buf: bytearray, align: int) -> None:
    rem = len(buf) % align
    if rem:
        buf.extend(b"\x00" * (align - rem))


def encode_camera_info_cdr(
    stamp_ns: int,
    frame_id: str,
    calib: CameraCalibration,
) -> bytes:
    """Serialize a ROS 2 sensor_msgs/msg/CameraInfo into OMG CDR v1 little-endian."""
    sec, nanosec = divmod(stamp_ns, 1_000_000_000)
    fid_b = frame_id.encode("utf-8") + b"\x00"
    model_b = calib.distortion_model.encode("utf-8") + b"\x00"

    payload = bytearray()
    # std_msgs/Header
    payload.extend(struct.pack("<iII", sec, nanosec, len(fid_b)))
    payload.extend(fid_b)

    # height, width, distortion_model
    _pad(payload, 4)
    payload.extend(struct.pack("<III", calib.height, calib.width, len(model_b)))
    payload.extend(model_b)

    # float64[] d
    _pad(payload, 4)
    payload.extend(struct.pack("<I", len(calib.d)))
    if calib.d:
        _pad(payload, 8)
        payload.extend(struct.pack(f"<{len(calib.d)}d", *calib.d))

    # float64[9] k, float64[9] r, float64[12] p
    _pad(payload, 8)
    payload.extend(struct.pack("<9d", *calib.k))
    payload.extend(struct.pack("<9d", *calib.r))
    payload.extend(struct.pack("<12d", *calib.p))

    # binning_x, binning_y, roi (4x uint32 + bool)
    payload.extend(struct.pack("<IIIIII?", calib.binning_x, calib.binning_y, 0, 0, 0, 0, False))

    return _CDR_LE_HEADER + bytes(payload)


def decode_camera_info_cdr(raw: bytes) -> tuple[int, str, CameraCalibration]:
    """Decode a CDR-encoded ROS 2 sensor_msgs/msg/CameraInfo.

    Returns (stamp_ns, frame_id, CameraCalibration).
    """
    if len(raw) < 16 or raw[:2] != b"\x00\x01":
        raise ValueError("Invalid CDR encapsulation header for CameraInfo")
    payload = memoryview(raw)[4:]
    pos = 0

    sec, nanosec, fid_len = struct.unpack_from("<iII", payload, pos)
    pos += 12
    frame_id = bytes(payload[pos : pos + fid_len]).rstrip(b"\x00").decode("utf-8")
    pos += fid_len

    if pos % 4:
        pos += 4 - (pos % 4)
    height, width, model_len = struct.unpack_from("<III", payload, pos)
    pos += 12
    distortion_model = bytes(payload[pos : pos + model_len]).rstrip(b"\x00").decode("utf-8")
    pos += model_len

    if pos % 4:
        pos += 4 - (pos % 4)
    (d_len,) = struct.unpack_from("<I", payload, pos)
    pos += 4
    d: list[float] = []
    if d_len > 0:
        if pos % 8:
            pos += 8 - (pos % 8)
        d = list(struct.unpack_from(f"<{d_len}d", payload, pos))
        pos += 8 * d_len

    if pos % 8:
        pos += 8 - (pos % 8)
    k = list(struct.unpack_from("<9d", payload, pos))
    pos += 72
    r = list(struct.unpack_from("<9d", payload, pos))
    pos += 72
    p = list(struct.unpack_from("<12d", payload, pos))
    pos += 96
    binning_x, binning_y = struct.unpack_from("<II", payload, pos)

    return (
        sec * 1_000_000_000 + nanosec,
        frame_id,
        CameraCalibration(
            width=width,
            height=height,
            distortion_model=distortion_model,
            d=d,
            k=k,
            r=r,
            p=p,
            binning_x=binning_x,
            binning_y=binning_y,
        ),
    )

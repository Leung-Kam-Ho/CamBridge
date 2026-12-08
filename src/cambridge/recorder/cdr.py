"""Pure-Python OMG CDR v1 serializer for ROS 2 sensor_msgs/msg/CompressedImage.

Produces byte-exact ROS 2 CDR payloads compatible with Foxglove Studio, Rerun,
and `ros2 bag` without requiring a local ROS 2 installation on the host.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass

ROS2_COMPRESSED_IMAGE_SCHEMA_NAME = "sensor_msgs/msg/CompressedImage"

ROS2_COMPRESSED_IMAGE_SCHEMA = """std_msgs/Header header
string format
uint8[] data
================================================================================
MSG: std_msgs/Header
builtin_interfaces/Time stamp
string frame_id
================================================================================
MSG: builtin_interfaces/Time
int32 sec
uint32 nanosec
"""

# CDR v1 Little-Endian encapsulation header
_CDR_LE_HEADER = b"\x00\x01\x00\x00"


@dataclass(slots=True)
class DecodedCompressedImage:
    """Decoded fields of a ROS 2 sensor_msgs/msg/CompressedImage message."""

    sec: int
    nanosec: int
    frame_id: str
    format: str
    data: bytes

    @property
    def stamp_ns(self) -> int:
        return self.sec * 1_000_000_000 + self.nanosec


def _pad4(buf: bytearray) -> None:
    """Pad bytearray to a 4-byte boundary relative to the start of the CDR payload."""
    rem = len(buf) & 3
    if rem:
        buf.extend(b"\x00" * (4 - rem))


def encode_compressed_image_cdr(
    stamp_ns: int,
    frame_id: str,
    fmt: str,
    data: bytes,
) -> bytes:
    """Encode a sensor_msgs/msg/CompressedImage into OMG CDR v1 little-endian bytes."""
    sec, nanosec = divmod(stamp_ns, 1_000_000_000)
    frame_id_bytes = frame_id.encode("utf-8") + b"\x00"
    fmt_bytes = fmt.encode("utf-8") + b"\x00"

    # Build payload separately so 4-byte CDR alignment is strictly relative to payload byte 0
    payload = bytearray()
    payload.extend(struct.pack("<iII", sec, nanosec, len(frame_id_bytes)))
    payload.extend(frame_id_bytes)

    _pad4(payload)
    payload.extend(struct.pack("<I", len(fmt_bytes)))
    payload.extend(fmt_bytes)

    _pad4(payload)
    payload.extend(struct.pack("<I", len(data)))
    payload.extend(data)

    return _CDR_LE_HEADER + bytes(payload)


def decode_compressed_image_cdr(raw: bytes) -> DecodedCompressedImage:
    """Decode an OMG CDR v1 little-endian sensor_msgs/msg/CompressedImage payload."""
    if len(raw) < 16:
        raise ValueError("CDR buffer too short for CompressedImage")
    if raw[:2] != b"\x00\x01":
        raise ValueError(f"Unsupported CDR encapsulation header: {raw[:4]!r}")

    payload = memoryview(raw)[4:]
    pos = 0

    sec, nanosec, frame_id_len = struct.unpack_from("<iII", payload, pos)
    pos += 12
    frame_id = bytes(payload[pos : pos + frame_id_len]).rstrip(b"\x00").decode("utf-8")
    pos += frame_id_len

    if pos & 3:
        pos += 4 - (pos & 3)
    (fmt_len,) = struct.unpack_from("<I", payload, pos)
    pos += 4
    fmt = bytes(payload[pos : pos + fmt_len]).rstrip(b"\x00").decode("utf-8")
    pos += fmt_len

    if pos & 3:
        pos += 4 - (pos & 3)
    (data_len,) = struct.unpack_from("<I", payload, pos)
    pos += 4
    data = bytes(payload[pos : pos + data_len])

    return DecodedCompressedImage(
        sec=sec,
        nanosec=nanosec,
        frame_id=frame_id,
        format=fmt,
        data=data,
    )

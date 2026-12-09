"""Core frame, device, stats, and wire-packet models for CamBridge."""

from __future__ import annotations

import struct
from dataclasses import dataclass, field
from typing import Literal

CodecType = Literal["jpeg", "h264"]
CameraStatus = Literal[
    "idle", "starting", "streaming", "recording", "reconnecting", "error", "stopped"
]

# Compact binary packet header for zero-overhead transport (Zenoh / IPC):
# Magic (4s = b"CBRG"), Version (B=1), Codec (B: 1=jpeg, 2=h264), Reserved (H=0),
# seq (Q), wall_ns (Q), mono_ns (Q), hw_pts_ns (q, -1 if None),
# width (H), height (H), meta_len (H), payload_len (I)
_PACKET_HEADER_FMT = "<4sBBHQQQqHHHI"
_PACKET_HEADER_SIZE = struct.calcsize(_PACKET_HEADER_FMT)
_PACKET_MAGIC = b"CBRG"
_CODEC_TO_ID: dict[str, int] = {"jpeg": 1, "h264": 2}
_ID_TO_CODEC: dict[int, CodecType] = {1: "jpeg", 2: "h264"}


@dataclass(slots=True)
class CapturedFrame:
    """A single compressed camera frame with accurate capture timestamps."""

    camera_id: str
    machine_id: str
    seq: int
    wall_ns: int
    mono_ns: int
    hw_pts_ns: int | None
    width: int
    height: int
    codec: CodecType
    data: bytes
    frame_id: str
    topic: str


@dataclass(slots=True)
class CameraDeviceInfo:
    """Persistent discovery metadata for a connected camera."""

    backend: str
    device_id: str
    name: str
    device_path: str | None = None
    by_id_path: str | None = None
    by_path_path: str | None = None
    model_id: str | None = None
    transport_type: str | None = None
    supported_formats: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return {
            "backend": self.backend,
            "device_id": self.device_id,
            "name": self.name,
            "device_path": self.device_path,
            "by_id_path": self.by_id_path,
            "by_path_path": self.by_path_path,
            "model_id": self.model_id,
            "transport_type": self.transport_type,
            "supported_formats": self.supported_formats,
        }


@dataclass(slots=True)
class CameraStats:
    """Live telemetry snapshot for a single camera."""

    camera_id: str
    machine_id: str
    name: str
    topic: str
    backend: str
    status: CameraStatus = "idle"
    target_fps: float = 30.0
    actual_fps: float = 0.0
    frames_captured: int = 0
    frames_dropped: int = 0
    drop_rate_pct: float = 0.0
    bandwidth_mbps: float = 0.0
    reconnects: int = 0
    width: int = 0
    height: int = 0
    codec: str = "jpeg"
    last_wall_ns: int = 0
    error: str | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "camera_id": self.camera_id,
            "machine_id": self.machine_id,
            "name": self.name,
            "topic": self.topic,
            "backend": self.backend,
            "status": self.status,
            "target_fps": self.target_fps,
            "actual_fps": round(self.actual_fps, 2),
            "frames_captured": self.frames_captured,
            "frames_dropped": self.frames_dropped,
            "drop_rate_pct": round(self.drop_rate_pct, 2),
            "bandwidth_mbps": round(self.bandwidth_mbps, 2),
            "reconnects": self.reconnects,
            "width": self.width,
            "height": self.height,
            "codec": self.codec,
            "last_wall_ns": self.last_wall_ns,
            "error": self.error,
        }


def encode_frame_packet(frame: CapturedFrame) -> bytes:
    """Serialize a CapturedFrame into a compact binary wire packet."""
    meta = f"{frame.machine_id}\0{frame.camera_id}\0{frame.frame_id}\0{frame.topic}".encode()
    codec_id = _CODEC_TO_ID[frame.codec]
    hw_pts = -1 if frame.hw_pts_ns is None else frame.hw_pts_ns
    header = struct.pack(
        _PACKET_HEADER_FMT,
        _PACKET_MAGIC,
        1,
        codec_id,
        0,
        frame.seq,
        frame.wall_ns,
        frame.mono_ns,
        hw_pts,
        frame.width,
        frame.height,
        len(meta),
        len(frame.data),
    )
    return header + meta + frame.data


def decode_frame_packet(buf: bytes) -> CapturedFrame:
    """Deserialize a binary wire packet back into a CapturedFrame."""
    if len(buf) < _PACKET_HEADER_SIZE:
        raise ValueError("Packet too short")
    (
        magic,
        version,
        codec_id,
        _reserved,
        seq,
        wall_ns,
        mono_ns,
        hw_pts,
        width,
        height,
        meta_len,
        payload_len,
    ) = struct.unpack_from(_PACKET_HEADER_FMT, buf, 0)
    if magic != _PACKET_MAGIC:
        raise ValueError(f"Invalid packet magic: {magic!r}")
    if version != 1:
        raise ValueError(f"Unsupported packet version: {version}")
    meta_start = _PACKET_HEADER_SIZE
    meta_end = meta_start + meta_len
    payload_end = meta_end + payload_len
    if len(buf) < payload_end:
        raise ValueError("Truncated packet payload")
    parts = buf[meta_start:meta_end].decode("utf-8").split("\0")
    if len(parts) != 4:
        raise ValueError("Malformed packet metadata")
    machine_id, camera_id, frame_id, topic = parts
    return CapturedFrame(
        camera_id=camera_id,
        machine_id=machine_id,
        seq=seq,
        wall_ns=wall_ns,
        mono_ns=mono_ns,
        hw_pts_ns=None if hw_pts < 0 else hw_pts,
        width=width,
        height=height,
        codec=_ID_TO_CODEC[codec_id],
        data=bytes(buf[meta_end:payload_end]),
        frame_id=frame_id,
        topic=topic,
    )

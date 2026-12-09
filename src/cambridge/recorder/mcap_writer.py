"""Thread-safe ROS 2-compatible MCAP writer for compressed camera streams."""

from __future__ import annotations

import threading
from pathlib import Path
from typing import BinaryIO

from mcap.writer import CompressionType, Writer

from cambridge.calibration import (
    ROS2_CAMERA_INFO_SCHEMA,
    ROS2_CAMERA_INFO_SCHEMA_NAME,
    CameraCalibration,
    encode_camera_info_cdr,
)
from cambridge.protocol import CapturedFrame
from cambridge.recorder.cdr import (
    ROS2_COMPRESSED_IMAGE_SCHEMA,
    ROS2_COMPRESSED_IMAGE_SCHEMA_NAME,
    encode_compressed_image_cdr,
)

_COMPRESSION_MAP: dict[str, CompressionType] = {
    "none": CompressionType.NONE,
    "lz4": CompressionType.LZ4,
    "zstd": CompressionType.ZSTD,
}


class McapCameraWriter:
    """Writes multi-camera CapturedFrames to a standard ROS 2 MCAP file."""

    def __init__(
        self,
        output_path: str | Path,
        compression: str = "none",
        metadata: dict[str, str] | None = None,
        calibrations: dict[str, tuple[str, CameraCalibration]] | None = None,
    ) -> None:
        self.output_path = Path(output_path)
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        self._file: BinaryIO = self.output_path.open("wb")
        comp = _COMPRESSION_MAP.get(compression, CompressionType.NONE)
        self._writer = Writer(self._file, compression=comp)
        self._writer.start(profile="ros2", library="cambridge-0.1.0")
        self._schema_id = self._writer.register_schema(
            name=ROS2_COMPRESSED_IMAGE_SCHEMA_NAME,
            encoding="ros2msg",
            data=ROS2_COMPRESSED_IMAGE_SCHEMA.encode("utf-8"),
        )
        self._calibrations: dict[str, tuple[str, CameraCalibration]] = dict(calibrations or {})
        self._cam_info_schema_id: int | None = None
        if self._calibrations:
            self._cam_info_schema_id = self._writer.register_schema(
                name=ROS2_CAMERA_INFO_SCHEMA_NAME,
                encoding="ros2msg",
                data=ROS2_CAMERA_INFO_SCHEMA.encode("utf-8"),
            )
        self._channels: dict[str, int] = {}
        self._cam_info_channels: dict[str, int] = {}
        self._lock = threading.Lock()
        self._closed = False
        self._message_count = 0
        self._bytes_written = 0

        if metadata:
            self._writer.add_metadata(
                name="cambridge.session",
                data={str(k): str(v) for k, v in metadata.items()},
            )

    @property
    def message_count(self) -> int:
        return self._message_count

    @property
    def bytes_written(self) -> int:
        return self._bytes_written

    def write_frame(self, frame: CapturedFrame) -> None:
        """Encode and append a single CapturedFrame as sensor_msgs/msg/CompressedImage."""
        cdr_bytes = encode_compressed_image_cdr(
            stamp_ns=frame.wall_ns,
            frame_id=frame.frame_id,
            fmt=frame.codec,
            data=frame.data,
        )
        with self._lock:
            if self._closed:
                return
            channel_id = self._channels.get(frame.topic)
            if channel_id is None:
                channel_id = self._writer.register_channel(
                    schema_id=self._schema_id,
                    topic=frame.topic,
                    message_encoding="cdr",
                    metadata={
                        "camera_id": frame.camera_id,
                        "machine_id": frame.machine_id,
                        "codec": frame.codec,
                        "width": str(frame.width),
                        "height": str(frame.height),
                    },
                )
                self._channels[frame.topic] = channel_id

            self._writer.add_message(
                channel_id=channel_id,
                log_time=frame.wall_ns,
                data=cdr_bytes,
                publish_time=frame.wall_ns,
                sequence=frame.seq,
            )
            self._message_count += 1
            self._bytes_written += len(cdr_bytes)

            # Write matching sensor_msgs/msg/CameraInfo if calibration is configured
            calib_entry = self._calibrations.get(frame.camera_id)
            if calib_entry is not None and self._cam_info_schema_id is not None:
                info_topic, calib = calib_entry
                info_chan_id = self._cam_info_channels.get(info_topic)
                if info_chan_id is None:
                    info_chan_id = self._writer.register_channel(
                        schema_id=self._cam_info_schema_id,
                        topic=info_topic,
                        message_encoding="cdr",
                        metadata={
                            "camera_id": frame.camera_id,
                            "machine_id": frame.machine_id,
                        },
                    )
                    self._cam_info_channels[info_topic] = info_chan_id
                info_cdr = encode_camera_info_cdr(
                    stamp_ns=frame.wall_ns,
                    frame_id=frame.frame_id,
                    calib=calib,
                )
                self._writer.add_message(
                    channel_id=info_chan_id,
                    log_time=frame.wall_ns,
                    data=info_cdr,
                    publish_time=frame.wall_ns,
                    sequence=frame.seq,
                )
                self._message_count += 1
                self._bytes_written += len(info_cdr)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._writer.finish()
            self._file.close()

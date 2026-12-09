"""Recording backends: ROS 2-compatible MCAP and standalone MP4 + JSONL."""

from cambridge.recorder.cdr import (
    ROS2_COMPRESSED_IMAGE_SCHEMA,
    ROS2_COMPRESSED_IMAGE_SCHEMA_NAME,
    decode_compressed_image_cdr,
    encode_compressed_image_cdr,
)
from cambridge.recorder.mcap_writer import McapCameraWriter
from cambridge.recorder.merger import expand_mcap_inputs, merge_mcap_files
from cambridge.recorder.mp4_writer import Mp4CameraWriter
from cambridge.recorder.ros2_metadata import write_ros2_bag_metadata
from cambridge.recorder.session import SessionRecorder, SessionSummary

__all__ = [
    "McapCameraWriter",
    "Mp4CameraWriter",
    "ROS2_COMPRESSED_IMAGE_SCHEMA",
    "ROS2_COMPRESSED_IMAGE_SCHEMA_NAME",
    "SessionRecorder",
    "SessionSummary",
    "decode_compressed_image_cdr",
    "encode_compressed_image_cdr",
    "expand_mcap_inputs",
    "merge_mcap_files",
    "write_ros2_bag_metadata",
]

"""Camera capture backends (macOS AVFoundation, Linux V4L2, and Mock)."""

from cambridge.capture.base import (
    CameraBackend,
    FrameCallback,
    create_backend,
    discover_all_devices,
)

__all__ = [
    "CameraBackend",
    "FrameCallback",
    "create_backend",
    "discover_all_devices",
]

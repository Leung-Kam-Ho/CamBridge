"""Abstract camera backend interface, device discovery, and factory."""

from __future__ import annotations

import platform
import sys
from abc import ABC, abstractmethod
from collections.abc import Callable

from cambridge.config import CameraConfig
from cambridge.protocol import CameraDeviceInfo, CapturedFrame

FrameCallback = Callable[[CapturedFrame], None]


class CameraBackend(ABC):
    """Base interface implemented by all OS-specific camera backends."""

    def __init__(self, config: CameraConfig, machine_id: str) -> None:
        self.config = config
        self.machine_id = machine_id
        self._running = False
        self._dropped_by_backend = 0

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def backend_dropped_frames(self) -> int:
        return self._dropped_by_backend

    @abstractmethod
    def start(self, on_frame: FrameCallback) -> None:
        """Open the camera and begin invoking on_frame for each captured frame."""

    @abstractmethod
    def stop(self) -> None:
        """Stop capturing and release hardware resources."""


def resolve_backend_name(requested: str) -> str:
    """Resolve 'auto' to the current platform's native capture backend."""
    if requested != "auto":
        return requested
    system = platform.system().lower()
    if system == "darwin":
        return "avfoundation"
    if system == "linux":
        return "v4l2"
    return "mock"


def discover_all_devices(include_mock: bool = False) -> list[CameraDeviceInfo]:
    """Discover all connected cameras on the current host with persistent IDs."""
    devices: list[CameraDeviceInfo] = []
    if sys.platform == "darwin":
        from cambridge.capture.avfoundation import list_avfoundation_devices

        devices.extend(list_avfoundation_devices())
    elif sys.platform.startswith("linux"):
        from cambridge.capture.v4l2 import list_v4l2_devices

        devices.extend(list_v4l2_devices())

    if include_mock:
        from cambridge.capture.mock import list_mock_devices

        devices.extend(list_mock_devices())
    return devices


def create_backend(config: CameraConfig, machine_id: str) -> CameraBackend:
    """Instantiate the appropriate CameraBackend for a CameraConfig."""
    backend_name = resolve_backend_name(config.backend)
    if backend_name == "mock":
        from cambridge.capture.mock import MockCameraBackend

        return MockCameraBackend(config=config, machine_id=machine_id)
    if backend_name == "avfoundation":
        from cambridge.capture.avfoundation import AVFoundationCameraBackend

        return AVFoundationCameraBackend(config=config, machine_id=machine_id)
    if backend_name == "v4l2":
        from cambridge.capture.v4l2 import V4L2CameraBackend

        return V4L2CameraBackend(config=config, machine_id=machine_id)
    raise ValueError(f"Unsupported camera backend: {backend_name}")

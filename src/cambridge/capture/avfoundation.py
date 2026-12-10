"""Native macOS AVFoundation camera discovery and capture backend.

Uses PyObjC bindings for AVFoundation, CoreMedia, Quartz/CoreVideo, and
libdispatch. Targets cameras persistently via AVCaptureDevice.uniqueID,
supports zero-decode MJPEG passthrough when exposed by the camera (with
automatic BGRA->JPEG fallback), and maps hardware CMSampleBuffer PTS
timestamps to host wall-clock nanoseconds.
"""

from __future__ import annotations

import ctypes
import io
import logging
import struct
import sys
import threading
import time
from types import SimpleNamespace
from typing import Any

from PIL import Image

from cambridge.capture.base import CameraBackend, FrameCallback
from cambridge.capture.h264_encoder import HardwareH264Encoder
from cambridge.config import CameraConfig
from cambridge.protocol import CameraDeviceInfo, CapturedFrame, CodecType

logger = logging.getLogger(__name__)

_JPEG_FOURCCS = {
    0x646D6231,  # 'dmb1' (OpenDML MJPEG)
    0x6A706567,  # 'jpeg'
}


def _fourcc_to_str(val: int) -> str:
    return struct.pack(">I", val & 0xFFFFFFFF).decode("ascii", errors="replace").strip()


_FW_LOCK = threading.Lock()
_FW_CACHE: tuple[Any, Any, Any, Any, Any] | None = None
_CV_FUNCS: SimpleNamespace | None = None
_CM_FUNCS: SimpleNamespace | None = None


def _import_macos_frameworks() -> tuple[Any, Any, Any, Any, Any]:
    """Import macOS frameworks and eagerly resolve CoreMedia/CoreVideo symbols once.

    PyObjC's lazy module importer (`objc._lazyimport`) is not thread-safe on first
    attribute access. Pre-resolving all functions under a lock prevents `KeyError`
    races when multiple cameras fire GCD callbacks concurrently.
    """
    global _FW_CACHE, _CV_FUNCS, _CM_FUNCS
    if _FW_CACHE is not None:
        return _FW_CACHE
    with _FW_LOCK:
        if _FW_CACHE is not None:
            return _FW_CACHE
        if sys.platform != "darwin":
            raise RuntimeError("AVFoundation backend is only available on macOS.")
        import AVFoundation
        import CoreMedia
        import dispatch
        import objc
        import Quartz

        _CM_FUNCS = SimpleNamespace(
            get_pts=CoreMedia.CMSampleBufferGetPresentationTimeStamp,
            get_host_clock=CoreMedia.CMClockGetHostTimeClock,
            clock_get_time=CoreMedia.CMClockGetTime,
            time_get_seconds=CoreMedia.CMTimeGetSeconds,
            get_data_buffer=CoreMedia.CMSampleBufferGetDataBuffer,
            block_get_len=CoreMedia.CMBlockBufferGetDataLength,
            block_copy_bytes=CoreMedia.CMBlockBufferCopyDataBytes,
            get_fmt_desc=CoreMedia.CMSampleBufferGetFormatDescription,
            fmt_get_dims=CoreMedia.CMVideoFormatDescriptionGetDimensions,
            get_image_buffer=CoreMedia.CMSampleBufferGetImageBuffer,
        )
        _CV_FUNCS = SimpleNamespace(
            lock_base=Quartz.CVPixelBufferLockBaseAddress,
            unlock_base=Quartz.CVPixelBufferUnlockBaseAddress,
            get_width=Quartz.CVPixelBufferGetWidth,
            get_height=Quartz.CVPixelBufferGetHeight,
            get_bpr=Quartz.CVPixelBufferGetBytesPerRow,
            get_base=Quartz.CVPixelBufferGetBaseAddress,
            lock_readonly=Quartz.kCVPixelBufferLock_ReadOnly,
        )
        _FW_CACHE = (AVFoundation, CoreMedia, Quartz, dispatch, objc)
        return _FW_CACHE


def _discovery_device_types(AVFoundation: Any) -> list[Any]:
    candidates = [
        "AVCaptureDeviceTypeBuiltInWideAngleCamera",
        "AVCaptureDeviceTypeExternal",
        "AVCaptureDeviceTypeExternalUnknown",
        "AVCaptureDeviceTypeContinuityCamera",
        "AVCaptureDeviceTypeDeskViewCamera",
    ]
    seen: set[Any] = set()
    device_types: list[Any] = []
    for name in candidates:
        val = getattr(AVFoundation, name, None)
        if val is not None and val not in seen:
            seen.add(val)
            device_types.append(val)
    return device_types


def _discover_av_devices() -> list[Any]:
    AVFoundation, _CoreMedia, _Quartz, _dispatch, _objc = _import_macos_frameworks()
    device_types = _discovery_device_types(AVFoundation)
    discovery_cls = AVFoundation.AVCaptureDeviceDiscoverySession
    session = discovery_cls.discoverySessionWithDeviceTypes_mediaType_position_(
        device_types,
        AVFoundation.AVMediaTypeVideo,
        AVFoundation.AVCaptureDevicePositionUnspecified,
    )
    return list(session.devices() or [])


def _transport_type_name(val: int) -> str:
    fourcc = _fourcc_to_str(val)
    mapping = {
        "usb ": "USB",
        "bltn": "Built-in",
        "virt": "Virtual",
        "pci ": "PCI",
        "nw  ": "Network/Continuity",
    }
    return mapping.get(fourcc.lower(), fourcc or str(val))


def list_avfoundation_devices() -> list[CameraDeviceInfo]:
    """Enumerate macOS cameras with persistent AVCaptureDevice.uniqueID values."""
    _AVFoundation, CoreMedia, _Quartz, _dispatch, _objc = _import_macos_frameworks()
    results: list[CameraDeviceInfo] = []

    for dev in _discover_av_devices():
        fmt_summaries: list[str] = []
        seen_summaries: set[str] = set()
        for fmt in dev.formats() or []:
            desc = fmt.formatDescription()
            if desc is None:
                continue
            sub_type = _fourcc_to_str(CoreMedia.CMFormatDescriptionGetMediaSubType(desc))
            dims = CoreMedia.CMVideoFormatDescriptionGetDimensions(desc)
            max_fps = 0.0
            for rng in fmt.videoSupportedFrameRateRanges() or []:
                max_fps = max(max_fps, float(rng.maxFrameRate()))
            summary = f"{sub_type} {dims.width}x{dims.height}@{max_fps:.0f}"
            if summary not in seen_summaries:
                seen_summaries.add(summary)
                fmt_summaries.append(summary)

        transport = None
        if hasattr(dev, "transportType"):
            try:
                transport = _transport_type_name(int(dev.transportType()))
            except Exception:
                transport = None

        results.append(
            CameraDeviceInfo(
                backend="avfoundation",
                device_id=str(dev.uniqueID()),
                name=str(dev.localizedName()),
                model_id=str(dev.modelID()) if hasattr(dev, "modelID") else None,
                transport_type=transport,
                supported_formats=fmt_summaries[:12],
            )
        )
    return results


def _build_delegate_class() -> type[Any]:
    """Lazily define the Objective-C AVCaptureVideoDataOutputSampleBufferDelegate class."""
    import Foundation
    import objc

    class CamBridgeSampleDelegate(Foundation.NSObject):  # type: ignore[misc]
        def initWithHandler_dropHandler_(self, handler: Any, drop_handler: Any) -> Any:
            self = objc.super(CamBridgeSampleDelegate, self).init()
            if self is None:
                return None
            self._handler = handler
            self._drop_handler = drop_handler
            return self

        def captureOutput_didOutputSampleBuffer_fromConnection_(
            self, output: Any, sample_buffer: Any, connection: Any
        ) -> None:
            with objc.autorelease_pool():
                try:
                    self._handler(sample_buffer)
                except Exception:
                    logger.exception("Error handling AVFoundation sample buffer")

        def captureOutput_didDropSampleBuffer_fromConnection_(
            self, output: Any, sample_buffer: Any, connection: Any
        ) -> None:
            if self._drop_handler is not None:
                self._drop_handler()

    return CamBridgeSampleDelegate


_DELEGATE_CLS: type[Any] | None = None


def _select_frame_duration(fmt: Any, target_fps: float, CoreMedia: Any) -> Any | None:
    """Select an exact CMTime frame duration within fmt's supported AVFrameRateRanges.

    AVFoundation validates setActiveVideoMinFrameDuration:/MaxFrameDuration: using
    exact CMTime comparison against the active format's AVFrameRateRange bounds.
    Many UVC cameras expose discrete durations such as 1000000/30000030 (30.00003 fps)
    or NTSC ratios like 1001/30000 (29.97 fps), where integer-rounded CMTimeMake(1, 30)
    lies outside the supported range and raises NSInvalidArgumentException.
    """
    ranges = list(fmt.videoSupportedFrameRateRanges() or [])
    if not ranges:
        return None

    best_rng = None
    best_dist = float("inf")
    for rng in ranges:
        min_fps = float(rng.minFrameRate())
        max_fps = float(rng.maxFrameRate())
        if min_fps <= target_fps <= max_fps:
            best_rng = rng
            break
        dist = min(abs(target_fps - min_fps), abs(target_fps - max_fps))
        if dist < best_dist:
            best_dist = dist
            best_rng = rng

    if best_rng is None:
        return None

    min_dur = best_rng.minFrameDuration()
    max_dur = best_rng.maxFrameDuration()
    if CoreMedia.CMTimeCompare(min_dur, max_dur) == 0:
        return min_dur

    min_fps = float(best_rng.minFrameRate())
    max_fps = float(best_rng.maxFrameRate())
    if target_fps >= max_fps:
        return min_dur
    if target_fps <= min_fps or target_fps <= 0:
        return max_dur

    rounded = int(round(target_fps))
    if abs(target_fps - rounded) < 1e-6:
        cand = CoreMedia.CMTimeMake(1, max(1, rounded))
    else:
        cand = CoreMedia.CMTimeMakeWithSeconds(1.0 / target_fps, 1_000_000)

    if CoreMedia.CMTimeCompare(cand, min_dur) < 0:
        return min_dur
    if CoreMedia.CMTimeCompare(cand, max_dur) > 0:
        return max_dur
    return cand


def _get_delegate_class() -> type[Any]:
    global _DELEGATE_CLS
    if _DELEGATE_CLS is None:
        _DELEGATE_CLS = _build_delegate_class()
    return _DELEGATE_CLS


class AVFoundationCameraBackend(CameraBackend):
    """Native macOS AVFoundation camera capture backend."""

    def __init__(self, config: CameraConfig, machine_id: str) -> None:
        super().__init__(config, machine_id)
        self._session: Any = None
        self._delegate: Any = None
        self._queue: Any = None
        self._on_frame: FrameCallback | None = None
        self._seq: int = 0
        self._passthrough_jpeg: bool = False
        self._h264_encoder: HardwareH264Encoder | None = None

    def _resolve_device(self, AVFoundation: Any) -> Any:
        if self.config.device_id:
            dev = AVFoundation.AVCaptureDevice.deviceWithUniqueID_(self.config.device_id)
            if dev is not None:
                return dev
            raise FileNotFoundError(
                f"AVFoundation camera '{self.config.id}' with uniqueID="
                f"{self.config.device_id!r} not found. Run 'cambridge devices' to inspect IDs."
            )

        devices = _discover_av_devices()
        if self.config.device_name_match:
            needle = self.config.device_name_match.lower()
            for dev in devices:
                if needle in str(dev.localizedName()).lower():
                    return dev
            raise FileNotFoundError(
                f"No macOS camera matching name {self.config.device_name_match!r}."
            )
        if not devices:
            raise FileNotFoundError("No macOS cameras found via AVFoundation.")
        return devices[0]

    def _select_best_format(self, device: Any, CoreMedia: Any) -> tuple[Any | None, bool]:
        """Select the closest AVCaptureDeviceFormat to requested width, height, fps, and codec."""
        target_w, target_h, target_fps = self.config.width, self.config.height, self.config.fps
        prefer_mjpeg = self.config.pixel_format in ("mjpeg", "auto")

        best_fmt = None
        best_is_jpeg = False
        best_score = float("inf")

        for fmt in device.formats() or []:
            desc = fmt.formatDescription()
            if desc is None:
                continue
            sub_type = int(CoreMedia.CMFormatDescriptionGetMediaSubType(desc))
            is_jpeg = sub_type in _JPEG_FOURCCS
            dims = CoreMedia.CMVideoFormatDescriptionGetDimensions(desc)

            fps_ok = False
            fps_penalty = 500.0
            for rng in fmt.videoSupportedFrameRateRanges() or []:
                if rng.minFrameRate() - 0.5 <= target_fps <= rng.maxFrameRate() + 0.5:
                    fps_ok = True
                    fps_penalty = 0.0
                    break
                dist = min(
                    abs(target_fps - float(rng.minFrameRate())),
                    abs(target_fps - float(rng.maxFrameRate())),
                )
                fps_penalty = min(fps_penalty, dist * 10.0)

            res_penalty = abs(dims.width - target_w) + abs(dims.height - target_h)
            codec_bonus = -50.0 if (prefer_mjpeg and is_jpeg) else 0.0
            score = res_penalty + fps_penalty + codec_bonus + (0.0 if fps_ok else 100.0)
            if score < best_score:
                best_score = score
                best_fmt = fmt
                best_is_jpeg = is_jpeg

        return best_fmt, best_is_jpeg

    def start(self, on_frame: FrameCallback) -> None:
        if self._running:
            return
        AVFoundation, CoreMedia, Quartz, dispatch, _objc = _import_macos_frameworks()

        auth_status = AVFoundation.AVCaptureDevice.authorizationStatusForMediaType_(
            AVFoundation.AVMediaTypeVideo
        )
        # 1 = Restricted, 2 = Denied
        if auth_status in (1, 2):
            raise PermissionError(
                "macOS camera permission denied. Grant Camera access to your terminal/app "
                "in System Settings -> Privacy & Security -> Camera."
            )

        device = self._resolve_device(AVFoundation)
        best_fmt, is_jpeg = self._select_best_format(device, CoreMedia)
        self._passthrough_jpeg = is_jpeg and (self.config.pixel_format != "h264")

        session = AVFoundation.AVCaptureSession.alloc().init()
        session.beginConfiguration()

        dev_input, err = AVFoundation.AVCaptureDeviceInput.deviceInputWithDevice_error_(
            device, None
        )
        if err is not None or dev_input is None:
            session.commitConfiguration()
            raise RuntimeError(f"Failed to open macOS camera '{self.config.id}': {err}")
        if not session.canAddInput_(dev_input):
            session.commitConfiguration()
            raise RuntimeError(f"Cannot add camera input for '{self.config.id}' to session.")
        session.addInput_(dev_input)

        # Configure hardware format and frame duration when lock succeeds
        locked, lock_err = device.lockForConfiguration_(None)
        if locked:
            try:
                if best_fmt is not None:
                    device.setActiveFormat_(best_fmt)
                    frame_dur = _select_frame_duration(best_fmt, float(self.config.fps), CoreMedia)
                    if frame_dur is not None:
                        try:
                            device.setActiveVideoMinFrameDuration_(frame_dur)
                            device.setActiveVideoMaxFrameDuration_(frame_dur)
                        except ValueError as exc:
                            logger.warning(
                                "Could not set frame duration on %s (%s); using format default.",
                                self.config.id,
                                exc,
                            )
            finally:
                device.unlockForConfiguration()
        else:
            logger.warning(
                "Could not lock device %s for format config: %s", self.config.id, lock_err
            )

        output = AVFoundation.AVCaptureVideoDataOutput.alloc().init()
        output.setAlwaysDiscardsLateVideoFrames_(True)
        if not self._passthrough_jpeg:
            output.setVideoSettings_(
                {Quartz.kCVPixelBufferPixelFormatTypeKey: Quartz.kCVPixelFormatType_32BGRA}
            )

        self._on_frame = on_frame
        self._seq = 0
        delegate_cls = _get_delegate_class()
        self._delegate = delegate_cls.alloc().initWithHandler_dropHandler_(
            self._handle_sample_buffer, self._on_backend_drop
        )
        self._queue = dispatch.dispatch_queue_create(
            f"com.cambridge.capture.{self.config.id}".encode(), None
        )
        output.setSampleBufferDelegate_queue_(self._delegate, self._queue)

        if not session.canAddOutput_(output):
            session.commitConfiguration()
            raise RuntimeError(f"Cannot add video output for '{self.config.id}'.")
        session.addOutput_(output)
        session.commitConfiguration()

        self._session = session
        self._running = True
        session.startRunning()

    def _on_backend_drop(self) -> None:
        self._dropped_by_backend += 1

    def _handle_sample_buffer(self, sample_buffer: Any) -> None:
        if not self._running or self._on_frame is None:
            return
        if _CM_FUNCS is None or _CV_FUNCS is None:
            _import_macos_frameworks()
        cm = _CM_FUNCS
        cv = _CV_FUNCS
        assert cm is not None and cv is not None

        now_wall_ns = time.time_ns()
        now_mono_ns = time.monotonic_ns()

        # Map hardware CMSampleBuffer PTS (on host time clock) to wall-clock ns
        pts = cm.get_pts(sample_buffer)
        host_now = cm.clock_get_time(cm.get_host_clock())
        pts_s = float(cm.time_get_seconds(pts))
        host_now_s = float(cm.time_get_seconds(host_now))
        hw_pts_ns = int(pts_s * 1_000_000_000) if pts_s > 0 else None
        delta_ns = int((host_now_s - pts_s) * 1_000_000_000) if pts_s > 0 else 0
        wall_ns = now_wall_ns - delta_ns if 0 <= delta_ns < 500_000_000 else now_wall_ns

        payload_bytes: bytes | None = None
        codec: CodecType = "jpeg"
        width = self.config.width
        height = self.config.height

        # Fast path: compressed JPEG CMBlockBuffer (zero decode!)
        block_buf = cm.get_data_buffer(sample_buffer) if self._passthrough_jpeg else None
        if block_buf is not None:
            length = cm.block_get_len(block_buf)
            if length > 0:
                status, data_out = cm.block_copy_bytes(
                    block_buf, 0, length, bytearray(length)
                )
                if status == 0:
                    payload_bytes = bytes(data_out)
                    fmt_desc = cm.get_fmt_desc(sample_buffer)
                    if fmt_desc is not None:
                        dims = cm.fmt_get_dims(fmt_desc)
                        width, height = int(dims.width), int(dims.height)

        # Fallback / H.264 path: CVPixelBuffer (32BGRA -> JPEG or VideoToolbox H.264)
        if payload_bytes is None:
            pixel_buf = cm.get_image_buffer(sample_buffer)
            if pixel_buf is None:
                return
            cv.lock_base(pixel_buf, cv.lock_readonly)
            try:
                width = int(cv.get_width(pixel_buf))
                height = int(cv.get_height(pixel_buf))
                bytes_per_row = int(cv.get_bpr(pixel_buf))
                base_addr = cv.get_base(pixel_buf)
                total_bytes = bytes_per_row * height
                if hasattr(base_addr, "as_buffer"):
                    raw_view = base_addr.as_buffer(total_bytes)
                else:
                    raw_view = ctypes.string_at(int(base_addr), total_bytes)
                img = Image.frombuffer(
                    "RGB", (width, height), raw_view, "raw", "BGRX", bytes_per_row, 1
                )
                if self.config.pixel_format == "h264":
                    if (
                        self._h264_encoder is None
                        or self._h264_encoder.width != width
                        or self._h264_encoder.height != height
                    ):
                        if self._h264_encoder is not None:
                            self._h264_encoder.close()
                        self._h264_encoder = HardwareH264Encoder(
                            width=width,
                            height=height,
                            fps=self.config.fps,
                            bit_rate=self.config.h264_bitrate,
                        )
                    payload_bytes = self._h264_encoder.encode_image(img)
                    codec = "h264"
                else:
                    out_buf = io.BytesIO()
                    img.save(out_buf, format="JPEG", quality=self.config.jpeg_quality)
                    payload_bytes = out_buf.getvalue()
            finally:
                cv.unlock_base(pixel_buf, cv.lock_readonly)

        if not payload_bytes:
            return

        frame = CapturedFrame(
            camera_id=self.config.id,
            machine_id=self.machine_id,
            seq=self._seq,
            wall_ns=wall_ns,
            mono_ns=now_mono_ns,
            hw_pts_ns=hw_pts_ns,
            width=width,
            height=height,
            codec=codec,
            data=payload_bytes,
            frame_id=self.config.frame_id or f"{self.config.id}_optical_frame",
            topic=self.config.topic or f"/cam/{self.config.id}/compressed",
        )
        self._seq += 1
        self._on_frame(frame)

    def stop(self) -> None:
        self._running = False
        if self._session is not None:
            try:
                self._session.stopRunning()
            except Exception:
                logger.exception("Error stopping AVFoundation capture session")
            self._session = None
        if self._h264_encoder is not None:
            self._h264_encoder.close()
            self._h264_encoder = None
        self._delegate = None
        self._queue = None
        self._on_frame = None

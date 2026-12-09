"""Native Linux V4L2 zero-decode MJPEG/H.264 capture and persistent discovery."""

from __future__ import annotations

import ctypes
import fcntl
import glob
import logging
import mmap
import os
import select
import sys
import threading
import time
from pathlib import Path

from cambridge.capture.base import CameraBackend, FrameCallback
from cambridge.config import CameraConfig
from cambridge.protocol import CameraDeviceInfo, CapturedFrame, CodecType

logger = logging.getLogger(__name__)

# Linux ioctl bit-packing constants (x86_64 / arm64 generic asm-generic/ioctl.h)
_IOC_NRBITS = 8
_IOC_TYPEBITS = 8
_IOC_SIZEBITS = 14
_IOC_NRSHIFT = 0
_IOC_TYPESHIFT = _IOC_NRSHIFT + _IOC_NRBITS
_IOC_SIZESHIFT = _IOC_TYPESHIFT + _IOC_TYPEBITS
_IOC_DIRSHIFT = _IOC_SIZESHIFT + _IOC_SIZEBITS
_IOC_WRITE = 1
_IOC_READ = 2


def _ioc(direction: int, ioc_type: str, nr: int, size: int) -> int:
    return (
        (direction << _IOC_DIRSHIFT)
        | (ord(ioc_type) << _IOC_TYPESHIFT)
        | (nr << _IOC_NRSHIFT)
        | (size << _IOC_SIZESHIFT)
    )


def _ior(ioc_type: str, nr: int, struct_cls: type[ctypes.Structure]) -> int:
    return _ioc(_IOC_READ, ioc_type, nr, ctypes.sizeof(struct_cls))


def _iow(ioc_type: str, nr: int, struct_cls: type[ctypes.Structure]) -> int:
    return _ioc(_IOC_WRITE, ioc_type, nr, ctypes.sizeof(struct_cls))


def _iowr(ioc_type: str, nr: int, struct_cls: type[ctypes.Structure]) -> int:
    return _ioc(_IOC_READ | _IOC_WRITE, ioc_type, nr, ctypes.sizeof(struct_cls))


def _fourcc(code: str) -> int:
    return ord(code[0]) | (ord(code[1]) << 8) | (ord(code[2]) << 16) | (ord(code[3]) << 24)


def _fourcc_str(val: int) -> str:
    return "".join(chr((val >> (8 * i)) & 0xFF) for i in range(4))


V4L2_CAP_VIDEO_CAPTURE = 0x00000001
V4L2_CAP_STREAMING = 0x04000000
V4L2_BUF_TYPE_VIDEO_CAPTURE = 1
V4L2_MEMORY_MMAP = 1
V4L2_FIELD_ANY = 0
V4L2_BUF_FLAG_TIMESTAMP_MASK = 0x0000E000
V4L2_BUF_FLAG_TIMESTAMP_MONOTONIC = 0x00002000

V4L2_PIX_FMT_MJPEG = _fourcc("MJPG")
V4L2_PIX_FMT_H264 = _fourcc("H264")


class _v4l2_capability(ctypes.Structure):
    _fields_ = [
        ("driver", ctypes.c_char * 16),
        ("card", ctypes.c_char * 32),
        ("bus_info", ctypes.c_char * 32),
        ("version", ctypes.c_uint32),
        ("capabilities", ctypes.c_uint32),
        ("device_caps", ctypes.c_uint32),
        ("reserved", ctypes.c_uint32 * 3),
    ]


class _v4l2_fmtdesc(ctypes.Structure):
    _fields_ = [
        ("index", ctypes.c_uint32),
        ("type", ctypes.c_uint32),
        ("flags", ctypes.c_uint32),
        ("description", ctypes.c_char * 32),
        ("pixelformat", ctypes.c_uint32),
        ("mbus_code", ctypes.c_uint32),
        ("reserved", ctypes.c_uint32 * 3),
    ]


class _v4l2_pix_format(ctypes.Structure):
    _fields_ = [
        ("width", ctypes.c_uint32),
        ("height", ctypes.c_uint32),
        ("pixelformat", ctypes.c_uint32),
        ("field", ctypes.c_uint32),
        ("bytesperline", ctypes.c_uint32),
        ("sizeimage", ctypes.c_uint32),
        ("colorspace", ctypes.c_uint32),
        ("priv", ctypes.c_uint32),
        ("flags", ctypes.c_uint32),
        ("ycbcr_enc", ctypes.c_uint32),
        ("quantization", ctypes.c_uint32),
        ("xfer_func", ctypes.c_uint32),
    ]


class _v4l2_format_union(ctypes.Union):
    _fields_ = [
        ("pix", _v4l2_pix_format),
        ("raw_data", ctypes.c_uint8 * 200),
        # `struct v4l2_window` in Linux's v4l2_format union holds pointers,
        # forcing 8-byte alignment (4 bytes padding after `type`, total size 208 on 64-bit).
        ("align_ptr", ctypes.c_void_p),
    ]


class _v4l2_format(ctypes.Structure):
    _fields_ = [
        ("type", ctypes.c_uint32),
        ("fmt", _v4l2_format_union),
    ]


class _v4l2_fract(ctypes.Structure):
    _fields_ = [
        ("numerator", ctypes.c_uint32),
        ("denominator", ctypes.c_uint32),
    ]


class _v4l2_captureparm(ctypes.Structure):
    _fields_ = [
        ("capability", ctypes.c_uint32),
        ("capturemode", ctypes.c_uint32),
        ("timeperframe", _v4l2_fract),
        ("extendedmode", ctypes.c_uint32),
        ("readbuffers", ctypes.c_uint32),
        ("reserved", ctypes.c_uint32 * 4),
    ]


class _v4l2_streamparm_union(ctypes.Union):
    _fields_ = [
        ("capture", _v4l2_captureparm),
        ("raw_data", ctypes.c_uint8 * 200),
    ]


class _v4l2_streamparm(ctypes.Structure):
    _fields_ = [
        ("type", ctypes.c_uint32),
        ("parm", _v4l2_streamparm_union),
    ]


class _v4l2_requestbuffers(ctypes.Structure):
    _fields_ = [
        ("count", ctypes.c_uint32),
        ("type", ctypes.c_uint32),
        ("memory", ctypes.c_uint32),
        ("capabilities", ctypes.c_uint32),
        ("flags", ctypes.c_uint8),
        ("reserved", ctypes.c_uint8 * 3),
    ]


class _timeval(ctypes.Structure):
    _fields_ = [
        ("tv_sec", ctypes.c_long),
        ("tv_usec", ctypes.c_long),
    ]


class _v4l2_timecode(ctypes.Structure):
    _fields_ = [
        ("type", ctypes.c_uint32),
        ("flags", ctypes.c_uint32),
        ("frames", ctypes.c_uint8),
        ("seconds", ctypes.c_uint8),
        ("minutes", ctypes.c_uint8),
        ("hours", ctypes.c_uint8),
        ("userbits", ctypes.c_uint8 * 4),
    ]


class _v4l2_buffer_m(ctypes.Union):
    _fields_ = [
        ("offset", ctypes.c_uint32),
        ("userptr", ctypes.c_ulong),
        ("planes", ctypes.c_void_p),
        ("fd", ctypes.c_int32),
    ]


class _v4l2_buffer(ctypes.Structure):
    _fields_ = [
        ("index", ctypes.c_uint32),
        ("type", ctypes.c_uint32),
        ("bytesused", ctypes.c_uint32),
        ("flags", ctypes.c_uint32),
        ("field", ctypes.c_uint32),
        ("timestamp", _timeval),
        ("timecode", _v4l2_timecode),
        ("sequence", ctypes.c_uint32),
        ("memory", ctypes.c_uint32),
        ("m", _v4l2_buffer_m),
        ("length", ctypes.c_uint32),
        ("reserved2", ctypes.c_uint32),
        ("request_fd", ctypes.c_int32),
    ]


VIDIOC_QUERYCAP = _ior("V", 0, _v4l2_capability)
VIDIOC_ENUM_FMT = _iowr("V", 2, _v4l2_fmtdesc)
VIDIOC_S_FMT = _iowr("V", 5, _v4l2_format)
VIDIOC_REQBUFS = _iowr("V", 8, _v4l2_requestbuffers)
VIDIOC_QUERYBUF = _iowr("V", 9, _v4l2_buffer)
VIDIOC_QBUF = _iowr("V", 15, _v4l2_buffer)
VIDIOC_DQBUF = _iowr("V", 17, _v4l2_buffer)
VIDIOC_STREAMON = _iow("V", 18, ctypes.c_int)
VIDIOC_STREAMOFF = _iow("V", 19, ctypes.c_int)
VIDIOC_S_PARM = _iowr("V", 22, _v4l2_streamparm)


def _symlink_map(directory: str) -> dict[str, str]:
    mapping: dict[str, str] = {}
    root = Path(directory)
    if not root.exists():
        return mapping
    for entry in sorted(root.iterdir()):
        try:
            real = os.path.realpath(entry)
            mapping.setdefault(real, str(entry))
        except OSError:
            continue
    return mapping


def list_v4l2_devices() -> list[CameraDeviceInfo]:
    """Discover Linux V4L2 video capture devices with persistent by-id and by-path IDs."""
    if not sys.platform.startswith("linux"):
        return []

    by_id = _symlink_map("/dev/v4l/by-id")
    by_path = _symlink_map("/dev/v4l/by-path")
    devices: list[CameraDeviceInfo] = []

    for dev_path in sorted(glob.glob("/dev/video*")):
        fd = -1
        try:
            fd = os.open(dev_path, os.O_RDWR | os.O_NONBLOCK)
            cap = _v4l2_capability()
            fcntl.ioctl(fd, VIDIOC_QUERYCAP, cap)
            active_caps = cap.device_caps or cap.capabilities
            if not (active_caps & V4L2_CAP_VIDEO_CAPTURE):
                continue

            formats: list[str] = []
            idx = 0
            while idx < 32:
                fmtdesc = _v4l2_fmtdesc(index=idx, type=V4L2_BUF_TYPE_VIDEO_CAPTURE)
                try:
                    fcntl.ioctl(fd, VIDIOC_ENUM_FMT, fmtdesc)
                except OSError:
                    break
                desc = fmtdesc.description.decode(errors="replace")
                formats.append(f"{_fourcc_str(fmtdesc.pixelformat)} ({desc})")
                idx += 1

            real_path = os.path.realpath(dev_path)
            id_link = by_id.get(real_path)
            path_link = by_path.get(real_path)
            bus_info = cap.bus_info.decode(errors="replace").strip()
            persistent_id = id_link or path_link or bus_info or dev_path

            devices.append(
                CameraDeviceInfo(
                    backend="v4l2",
                    device_id=persistent_id,
                    name=cap.card.decode(errors="replace").strip() or dev_path,
                    device_path=dev_path,
                    by_id_path=id_link,
                    by_path_path=path_link,
                    model_id=bus_info or None,
                    transport_type="USB" if "usb" in bus_info.lower() else "V4L2",
                    supported_formats=formats,
                )
            )
        except OSError:
            continue
        finally:
            if fd >= 0:
                os.close(fd)

    return devices


class V4L2CameraBackend(CameraBackend):
    """Native Linux V4L2 zero-decode mmap capture backend."""

    def __init__(self, config: CameraConfig, machine_id: str) -> None:
        super().__init__(config, machine_id)
        self._fd: int = -1
        self._buffers: list[mmap.mmap] = []
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._codec: CodecType = "jpeg"
        self._width = config.width
        self._height = config.height

    def _resolve_device_path(self) -> str:
        if self.config.device_id:
            if os.path.exists(self.config.device_id):
                return os.path.realpath(self.config.device_id)
            for dev in list_v4l2_devices():
                if self.config.device_id in (
                    dev.device_id,
                    dev.by_id_path,
                    dev.by_path_path,
                    dev.model_id,
                    dev.device_path,
                ):
                    if dev.device_path:
                        return dev.device_path
            raise RuntimeError(f"V4L2 device '{self.config.device_id}' not found.")

        devices = list_v4l2_devices()
        if not devices:
            raise RuntimeError("No V4L2 capture devices found under /dev/video*.")

        if self.config.device_name_match:
            needle = self.config.device_name_match.lower()
            for dev in devices:
                if needle in dev.name.lower() and dev.device_path:
                    return dev.device_path
            raise RuntimeError(
                f"No V4L2 camera matching device_name_match='{self.config.device_name_match}'."
            )

        assert devices[0].device_path is not None
        return devices[0].device_path

    def start(self, on_frame: FrameCallback) -> None:
        if self._running:
            return
        if not sys.platform.startswith("linux"):
            raise RuntimeError("V4L2 backend is only supported on Linux.")

        dev_path = self._resolve_device_path()
        self._fd = os.open(dev_path, os.O_RDWR | os.O_NONBLOCK)
        try:
            pix_fmt = (
                V4L2_PIX_FMT_H264 if self.config.pixel_format == "h264" else V4L2_PIX_FMT_MJPEG
            )
            self._codec = "h264" if self.config.pixel_format == "h264" else "jpeg"

            fmt = _v4l2_format()
            fmt.type = V4L2_BUF_TYPE_VIDEO_CAPTURE
            fmt.fmt.pix.width = self.config.width
            fmt.fmt.pix.height = self.config.height
            fmt.fmt.pix.pixelformat = pix_fmt
            fmt.fmt.pix.field = V4L2_FIELD_ANY
            fcntl.ioctl(self._fd, VIDIOC_S_FMT, fmt)
            self._width = int(fmt.fmt.pix.width)
            self._height = int(fmt.fmt.pix.height)

            # Set target FPS (best effort; some cameras ignore S_PARM)
            try:
                parm = _v4l2_streamparm()
                parm.type = V4L2_BUF_TYPE_VIDEO_CAPTURE
                parm.parm.capture.timeperframe.numerator = 1
                parm.parm.capture.timeperframe.denominator = max(1, int(round(self.config.fps)))
                fcntl.ioctl(self._fd, VIDIOC_S_PARM, parm)
            except OSError:
                logger.debug("V4L2 device %s did not accept VIDIOC_S_PARM", dev_path)

            req = _v4l2_requestbuffers(
                count=4,
                type=V4L2_BUF_TYPE_VIDEO_CAPTURE,
                memory=V4L2_MEMORY_MMAP,
            )
            fcntl.ioctl(self._fd, VIDIOC_REQBUFS, req)
            if req.count < 2:
                raise RuntimeError(f"Insufficient V4L2 mmap buffers ({req.count}) on {dev_path}")

            self._buffers = []
            for i in range(req.count):
                buf = _v4l2_buffer(
                    index=i,
                    type=V4L2_BUF_TYPE_VIDEO_CAPTURE,
                    memory=V4L2_MEMORY_MMAP,
                )
                fcntl.ioctl(self._fd, VIDIOC_QUERYBUF, buf)
                mm = mmap.mmap(
                    self._fd,
                    buf.length,
                    flags=mmap.MAP_SHARED,
                    prot=mmap.PROT_READ | mmap.PROT_WRITE,
                    offset=buf.m.offset,
                )
                self._buffers.append(mm)
                fcntl.ioctl(self._fd, VIDIOC_QBUF, buf)

            buf_type = ctypes.c_int(V4L2_BUF_TYPE_VIDEO_CAPTURE)
            fcntl.ioctl(self._fd, VIDIOC_STREAMON, buf_type)
        except Exception:
            self._cleanup_fd()
            raise

        self._stop_event.clear()
        self._running = True
        self._thread = threading.Thread(
            target=self._capture_loop,
            args=(on_frame,),
            name=f"v4l2-cam-{self.config.id}",
            daemon=True,
        )
        self._thread.start()

    def _capture_loop(self, on_frame: FrameCallback) -> None:
        seq = 0
        topic = self.config.topic or f"/cam/{self.config.id}/compressed"
        frame_id = self.config.frame_id or f"{self.config.id}_optical_frame"

        while not self._stop_event.is_set():
            ready, _, _ = select.select([self._fd], [], [], 0.25)
            if not ready:
                continue

            buf = _v4l2_buffer(
                type=V4L2_BUF_TYPE_VIDEO_CAPTURE,
                memory=V4L2_MEMORY_MMAP,
            )
            try:
                fcntl.ioctl(self._fd, VIDIOC_DQBUF, buf)
            except BlockingIOError:
                continue
            except OSError:
                if self._stop_event.is_set():
                    break
                logger.exception("VIDIOC_DQBUF failed on %s", self.config.id)
                continue

            now_wall_ns = time.time_ns()
            now_mono_ns = time.monotonic_ns()

            # Convert kernel timestamp accurately to wall_ns
            ts_ns = int(buf.timestamp.tv_sec) * 1_000_000_000 + int(buf.timestamp.tv_usec) * 1_000
            hw_pts_ns: int | None = ts_ns if ts_ns > 0 else None
            wall_ns = now_wall_ns
            if ts_ns > 0:
                if (buf.flags & V4L2_BUF_FLAG_TIMESTAMP_MASK) == V4L2_BUF_FLAG_TIMESTAMP_MONOTONIC:
                    delta = now_mono_ns - ts_ns
                    if 0 <= delta <= 500_000_000:
                        wall_ns = now_wall_ns - delta
                else:
                    wall_ns = ts_ns

            mm = self._buffers[buf.index]
            mm.seek(0)
            payload = mm.read(buf.bytesused)

            try:
                fcntl.ioctl(self._fd, VIDIOC_QBUF, buf)
            except OSError:
                if not self._stop_event.is_set():
                    logger.exception("VIDIOC_QBUF failed on %s", self.config.id)

            if not payload:
                continue

            frame = CapturedFrame(
                camera_id=self.config.id,
                machine_id=self.machine_id,
                seq=seq,
                wall_ns=wall_ns,
                mono_ns=now_mono_ns,
                hw_pts_ns=hw_pts_ns,
                width=self._width,
                height=self._height,
                codec=self._codec,
                data=payload,
                frame_id=frame_id,
                topic=topic,
            )
            seq += 1
            on_frame(frame)

    def _cleanup_fd(self) -> None:
        if self._fd >= 0:
            try:
                buf_type = ctypes.c_int(V4L2_BUF_TYPE_VIDEO_CAPTURE)
                fcntl.ioctl(self._fd, VIDIOC_STREAMOFF, buf_type)
            except OSError:
                pass
        for mm in self._buffers:
            try:
                mm.close()
            except Exception:
                pass
        self._buffers.clear()
        if self._fd >= 0:
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = -1

    def stop(self) -> None:
        self._running = False
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None
        self._cleanup_fd()

"""Hardware-accelerated H.264 encoder (macOS VideoToolbox / software fallback)."""

from __future__ import annotations

import logging
import sys
from fractions import Fraction
from typing import Any

import av
from PIL import Image

logger = logging.getLogger(__name__)


class HardwareH264Encoder:
    """Encodes RGB/BGRA frames into Annex-B H.264 packets using VideoToolbox on macOS."""

    def __init__(
        self,
        width: int,
        height: int,
        fps: float = 30.0,
        bit_rate: int = 8_000_000,
    ) -> None:
        self.width = width
        self.height = height
        self.fps = max(1, int(round(fps)))
        self.bit_rate = bit_rate

        candidates = (
            ["h264_videotoolbox", "libx264"]
            if sys.platform == "darwin"
            else ["libx264", "h264_v4l2m2m"]
        )
        ctx: Any = None
        last_err: Exception | None = None
        for codec_name in candidates:
            try:
                c = av.CodecContext.create(codec_name, "w")
                c.width = width
                c.height = height
                c.pix_fmt = "yuv420p"
                c.time_base = Fraction(1, self.fps)
                c.bit_rate = bit_rate
                c.gop_size = self.fps  # 1 keyframe per second for fast seeking/splitting
                if codec_name == "libx264":
                    c.options = {"preset": "ultrafast", "tune": "zerolatency"}
                elif codec_name == "h264_videotoolbox":
                    c.options = {"realtime": "1", "allow_sw": "1"}
                c.open()
                ctx = c
                self.codec_name = codec_name
                break
            except Exception as exc:
                last_err = exc
                continue
        if ctx is None:
            raise RuntimeError(f"Could not initialize any H.264 encoder: {last_err}")

        self._ctx = ctx
        self._pts = 0
        logger.info(
            "Initialized H.264 encoder '%s' (%dx%d @ %dfps)",
            self.codec_name,
            width,
            height,
            self.fps,
        )

    def encode_image(self, image: Image.Image) -> bytes:
        """Encode a PIL Image into raw Annex-B H.264 bytes."""
        frame = av.VideoFrame.from_image(image).reformat(
            width=self.width,
            height=self.height,
            format="yuv420p",
        )
        frame.pts = self._pts
        self._pts += 1
        packets = self._ctx.encode(frame)
        if not packets:
            return b""
        return b"".join(bytes(p) for p in packets)

    def close(self) -> None:
        try:
            self._ctx.encode(None)
        except Exception:
            pass

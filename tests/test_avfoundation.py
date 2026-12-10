"""Tests for AVFoundation frame-duration selection."""

from __future__ import annotations

import sys
from dataclasses import dataclass
from fractions import Fraction

import pytest

from cambridge.capture.avfoundation import _select_frame_duration


@dataclass(frozen=True)
class _FakeCMTime:
    value: int
    timescale: int

    def as_fraction(self) -> Fraction:
        return Fraction(self.value, self.timescale)


class _FakeCoreMedia:
    @staticmethod
    def CMTimeMake(value: int, timescale: int) -> _FakeCMTime:
        return _FakeCMTime(int(value), int(timescale))

    @staticmethod
    def CMTimeMakeWithSeconds(seconds: float, timescale: int) -> _FakeCMTime:
        return _FakeCMTime(int(round(seconds * timescale)), int(timescale))

    @staticmethod
    def CMTimeCompare(a: _FakeCMTime, b: _FakeCMTime) -> int:
        fa, fb = a.as_fraction(), b.as_fraction()
        if fa < fb:
            return -1
        if fa > fb:
            return 1
        return 0


class _FakeRange:
    def __init__(self, min_dur: _FakeCMTime, max_dur: _FakeCMTime) -> None:
        self._min_dur = min_dur
        self._max_dur = max_dur

    def minFrameDuration(self) -> _FakeCMTime:
        return self._min_dur

    def maxFrameDuration(self) -> _FakeCMTime:
        return self._max_dur

    def maxFrameRate(self) -> float:
        return float(self._min_dur.timescale) / float(self._min_dur.value)

    def minFrameRate(self) -> float:
        return float(self._max_dur.timescale) / float(self._max_dur.value)


class _FakeFormat:
    def __init__(self, ranges: list[_FakeRange]) -> None:
        self._ranges = ranges

    def videoSupportedFrameRateRanges(self) -> list[_FakeRange]:
        return self._ranges


def test_discrete_uvc_30_00003_fps_uses_exact_duration() -> None:
    """Reproduces AVFoundation Tundra error: 1000000/30000030 vs CMTimeMake(1, 30)."""
    exact = _FakeCMTime(1_000_000, 30_000_030)
    fmt = _FakeFormat([_FakeRange(exact, exact)])

    dur = _select_frame_duration(fmt, 30.0, _FakeCoreMedia)
    assert dur == exact


def test_discrete_ntsc_29_97_fps_uses_exact_duration() -> None:
    exact = _FakeCMTime(1001, 30000)
    fmt = _FakeFormat([_FakeRange(exact, exact)])

    dur = _select_frame_duration(fmt, 30.0, _FakeCoreMedia)
    assert dur == exact


def test_multiple_discrete_ranges_picks_closest() -> None:
    d30 = _FakeCMTime(1_000_000, 30_000_030)
    d25 = _FakeCMTime(1_000_000, 25_000_000)
    d15 = _FakeCMTime(1_000_000, 15_000_000)
    fmt = _FakeFormat([_FakeRange(d30, d30), _FakeRange(d25, d25), _FakeRange(d15, d15)])

    assert _select_frame_duration(fmt, 30.0, _FakeCoreMedia) == d30
    assert _select_frame_duration(fmt, 25.0, _FakeCoreMedia) == d25
    assert _select_frame_duration(fmt, 20.0, _FakeCoreMedia) in (d25, d15)
    assert _select_frame_duration(fmt, 10.0, _FakeCoreMedia) == d15
    assert _select_frame_duration(fmt, 60.0, _FakeCoreMedia) == d30


def test_continuous_range_inside_and_clamped() -> None:
    min_dur = _FakeCMTime(1, 60)
    max_dur = _FakeCMTime(1, 15)
    fmt = _FakeFormat([_FakeRange(min_dur, max_dur)])

    assert _select_frame_duration(fmt, 30.0, _FakeCoreMedia) == _FakeCMTime(1, 30)
    assert _select_frame_duration(fmt, 60.0, _FakeCoreMedia) == min_dur
    assert _select_frame_duration(fmt, 120.0, _FakeCoreMedia) == min_dur
    assert _select_frame_duration(fmt, 15.0, _FakeCoreMedia) == max_dur
    assert _select_frame_duration(fmt, 5.0, _FakeCoreMedia) == max_dur


def test_empty_ranges_returns_none() -> None:
    fmt = _FakeFormat([])
    assert _select_frame_duration(fmt, 30.0, _FakeCoreMedia) is None


@pytest.mark.skipif(sys.platform != "darwin", reason="macOS CoreMedia only")
def test_real_coremedia_exact_uvc_range() -> None:
    import CoreMedia

    exact = CoreMedia.CMTimeMake(1_000_000, 30_000_030)

    class _RealRange:
        def minFrameDuration(self):
            return exact

        def maxFrameDuration(self):
            return exact

        def minFrameRate(self) -> float:
            return 30_000_030 / 1_000_000

        def maxFrameRate(self) -> float:
            return 30_000_030 / 1_000_000

    fmt = _FakeFormat([_RealRange()])
    dur = _select_frame_duration(fmt, 30.0, CoreMedia)
    assert CoreMedia.CMTimeCompare(dur, exact) == 0

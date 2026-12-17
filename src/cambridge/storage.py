"""Disk storage monitoring and low-space guard helpers for CamBridge hosts."""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

_GIB = 1024 * 1024 * 1024
_MIB = 1024 * 1024

StorageHealthLevel = Literal["ok", "warn", "critical", "unknown"]


@dataclass(slots=True)
class StorageStatus:
    """Snapshot of disk usage and recording headroom for a storage directory."""

    path: str
    available: bool
    total_bytes: int = 0
    used_bytes: int = 0
    free_bytes: int = 0
    free_gb: float = 0.0
    total_gb: float = 0.0
    used_pct: float = 0.0
    status: StorageHealthLevel = "unknown"
    min_free_gb: float = 2.0
    warn_free_gb: float = 20.0
    write_rate_mb_s: float = 0.0
    eta_seconds: float | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "path": self.path,
            "available": self.available,
            "total_bytes": self.total_bytes,
            "used_bytes": self.used_bytes,
            "free_bytes": self.free_bytes,
            "free_gb": round(self.free_gb, 2),
            "total_gb": round(self.total_gb, 2),
            "used_pct": round(self.used_pct, 1),
            "status": self.status,
            "min_free_gb": self.min_free_gb,
            "warn_free_gb": self.warn_free_gb,
            "write_rate_mb_s": round(self.write_rate_mb_s, 2),
            "eta_seconds": round(self.eta_seconds, 1) if self.eta_seconds is not None else None,
            "error": self.error,
        }


def _nearest_existing_path(path: Path) -> Path:
    """Walk upward until an existing directory/mount point is found for disk_usage."""
    cur = path.expanduser()
    try:
        cur = cur.resolve()
    except OSError:
        pass
    while not cur.exists() and cur != cur.parent:
        cur = cur.parent
    return cur


def read_storage_status(
    path: str | Path,
    *,
    min_free_gb: float = 2.0,
    warn_free_gb: float = 20.0,
    write_bytes_per_s: float = 0.0,
) -> StorageStatus:
    """Read disk usage for `path`, classify health, and estimate remaining recording ETA."""
    raw_str = str(path)
    target = _nearest_existing_path(Path(path))
    try:
        usage = shutil.disk_usage(target)
    except OSError as exc:
        return StorageStatus(
            path=raw_str,
            available=False,
            status="unknown",
            min_free_gb=min_free_gb,
            warn_free_gb=warn_free_gb,
            error=f"{type(exc).__name__}: {exc}",
        )

    total_bytes = int(usage.total)
    used_bytes = int(usage.used)
    free_bytes = int(usage.free)
    free_gb = free_bytes / _GIB
    total_gb = total_bytes / _GIB
    used_pct = (100.0 * used_bytes / total_bytes) if total_bytes > 0 else 0.0

    if min_free_gb > 0 and free_gb <= min_free_gb:
        level: StorageHealthLevel = "critical"
    elif warn_free_gb > 0 and free_gb <= warn_free_gb:
        level = "warn"
    else:
        level = "ok"

    write_rate_mb_s = max(0.0, write_bytes_per_s) / _MIB
    eta_seconds: float | None = None
    if write_bytes_per_s > 0:
        reserve_bytes = int(max(0.0, min_free_gb) * _GIB)
        usable_bytes = max(0, free_bytes - reserve_bytes)
        eta_seconds = usable_bytes / write_bytes_per_s

    return StorageStatus(
        path=raw_str,
        available=True,
        total_bytes=total_bytes,
        used_bytes=used_bytes,
        free_bytes=free_bytes,
        free_gb=free_gb,
        total_gb=total_gb,
        used_pct=used_pct,
        status=level,
        min_free_gb=min_free_gb,
        warn_free_gb=warn_free_gb,
        write_rate_mb_s=write_rate_mb_s,
        eta_seconds=eta_seconds,
    )


def has_sufficient_space(
    path: str | Path,
    min_free_gb: float = 2.0,
    warn_free_gb: float = 20.0,
) -> tuple[bool, StorageStatus]:
    """Return `(ok, status)` checking whether free space exceeds `min_free_gb`."""
    status = read_storage_status(path, min_free_gb=min_free_gb, warn_free_gb=warn_free_gb)
    if min_free_gb <= 0 or not status.available:
        return True, status
    return status.free_gb > min_free_gb, status

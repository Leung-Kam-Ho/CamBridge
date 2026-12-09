"""Inter-machine clock synchronization health monitor (4-timestamp RTT + Chrony)."""

from __future__ import annotations

import re
import shutil
import subprocess
import time
from dataclasses import dataclass
from typing import Literal

from cambridge.transport.zenoh_bus import ZenohBus

ClockStatus = Literal["ok", "warn", "error", "unknown"]


@dataclass(slots=True)
class ChronyInfo:
    """Parsed summary from `chronyc tracking`."""

    available: bool = False
    reference_id: str | None = None
    stratum: int | None = None
    system_time_ms: float | None = None
    last_offset_ms: float | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "available": self.available,
            "reference_id": self.reference_id,
            "stratum": self.stratum,
            "system_time_ms": (
                round(self.system_time_ms, 4) if self.system_time_ms is not None else None
            ),
            "last_offset_ms": (
                round(self.last_offset_ms, 4) if self.last_offset_ms is not None else None
            ),
        }


@dataclass(slots=True)
class ClockHealth:
    """Measured clock skew and RTT between controller and an agent host."""

    machine_id: str
    offset_ns: int = 0
    offset_ms: float = 0.0
    rtt_ms: float = 0.0
    status: ClockStatus = "unknown"
    last_probe_ns: int = 0
    chrony: dict[str, object] | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, object]:
        return {
            "machine_id": self.machine_id,
            "offset_ns": self.offset_ns,
            "offset_ms": round(self.offset_ms, 3),
            "rtt_ms": round(self.rtt_ms, 3),
            "status": self.status,
            "last_probe_ns": self.last_probe_ns,
            "chrony": self.chrony,
            "error": self.error,
        }


def compute_ntp_offset(t1_ns: int, t2_ns: int, t3_ns: int, t4_ns: int) -> tuple[int, int]:
    """Compute (offset_ns, rtt_ns) using the standard 4-timestamp NTP exchange.

    offset_ns > 0 means the remote host's clock is ahead of the local clock by offset_ns.
    Subtract offset_ns from remote timestamps to align them onto the local clock.
    """
    rtt_ns = max(0, (t4_ns - t1_ns) - (t3_ns - t2_ns))
    offset_ns = ((t2_ns - t1_ns) + (t3_ns - t4_ns)) // 2
    return offset_ns, rtt_ns


def classify_clock_status(
    offset_ms: float,
    warn_offset_ms: float = 2.0,
    error_offset_ms: float = 10.0,
) -> ClockStatus:
    """Classify clock health against warn/error thresholds."""
    abs_ms = abs(offset_ms)
    if abs_ms >= error_offset_ms:
        return "error"
    if abs_ms >= warn_offset_ms:
        return "warn"
    return "ok"


def parse_chrony_tracking(output: str) -> ChronyInfo:
    """Parse `chronyc tracking` stdout into a structured ChronyInfo."""
    info = ChronyInfo(available=True)
    for line in output.splitlines():
        if ":" not in line:
            continue
        key, val = [part.strip() for part in line.split(":", 1)]
        if key == "Reference ID":
            info.reference_id = val
        elif key == "Stratum":
            try:
                info.stratum = int(val.split()[0])
            except (ValueError, IndexError):
                pass
        elif key == "System time":
            # Example: "0.000123456 seconds fast of NTP time"
            m = re.match(r"([+-]?\d+(?:\.\d+)?)\s+seconds\s+(fast|slow)", val)
            if m:
                sec = float(m.group(1))
                sign = 1.0 if m.group(2) == "fast" else -1.0
                info.system_time_ms = sign * sec * 1000.0
        elif key == "Last offset":
            m = re.match(r"([+-]?\d+(?:\.\d+)?)\s+seconds", val)
            if m:
                info.last_offset_ms = float(m.group(1)) * 1000.0
    return info


def read_chrony_tracking(timeout_s: float = 1.0) -> ChronyInfo:
    """Query local `chronyc tracking` if Chrony is installed and running."""
    chronyc = shutil.which("chronyc")
    if chronyc is None:
        return ChronyInfo(available=False)
    try:
        proc = subprocess.run(
            [chronyc, "tracking"],
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            return ChronyInfo(available=False)
        return parse_chrony_tracking(proc.stdout)
    except Exception:
        return ChronyInfo(available=False)


def probe_remote_clock(
    bus: ZenohBus,
    machine_id: str,
    samples: int = 3,
    warn_offset_ms: float = 2.0,
    error_offset_ms: float = 10.0,
    timeout_s: float = 2.0,
) -> ClockHealth:
    """Measure remote agent clock offset by picking the minimum-RTT sample out of N probes."""
    key_expr = bus.topics.agent_cmd(machine_id)
    best: tuple[int, int, dict[str, object] | None] | None = None  # (rtt_ns, offset_ns, chrony)

    for _ in range(max(1, samples)):
        t1_ns = time.time_ns()
        try:
            reply = bus.call_rpc(
                key_expr,
                {"action": "clock_ping", "t1_ns": t1_ns},
                timeout=timeout_s,
            )
            t4_ns = time.time_ns()
        except Exception as exc:
            if best is None:
                return ClockHealth(
                    machine_id=machine_id,
                    status="unknown",
                    last_probe_ns=time.time_ns(),
                    error=str(exc),
                )
            continue

        if not reply.get("ok", True):
            continue
        t2_ns = int(reply["t2_ns"])
        t3_ns = int(reply["t3_ns"])
        offset_ns, rtt_ns = compute_ntp_offset(t1_ns, t2_ns, t3_ns, t4_ns)
        chrony_data = reply.get("chrony")
        if best is None or rtt_ns < best[0]:
            best = (rtt_ns, offset_ns, chrony_data if isinstance(chrony_data, dict) else None)

    if best is None:
        return ClockHealth(
            machine_id=machine_id,
            status="unknown",
            last_probe_ns=time.time_ns(),
            error="No valid clock_ping reply received.",
        )

    rtt_ns, offset_ns, chrony_data = best
    offset_ms = offset_ns / 1_000_000.0
    rtt_ms = rtt_ns / 1_000_000.0
    status = classify_clock_status(
        offset_ms,
        warn_offset_ms=warn_offset_ms,
        error_offset_ms=error_offset_ms,
    )
    return ClockHealth(
        machine_id=machine_id,
        offset_ns=offset_ns,
        offset_ms=offset_ms,
        rtt_ms=rtt_ms,
        status=status,
        last_probe_ns=time.time_ns(),
        chrony=chrony_data,
    )

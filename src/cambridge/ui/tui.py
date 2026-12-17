"""Textual TUI client for headless / SSH multi-camera and ROS 2 monitoring & control."""

from __future__ import annotations

import asyncio
import json
import urllib.request
from typing import Any

from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Vertical
from textual.widgets import DataTable, Footer, Header, Static


class CamBridgeTUI(App[None]):
    """Terminal dashboard for CamBridge (supports remote HTTP URL or local controller)."""

    TITLE = "CamBridge TUI"
    CSS = """
    Screen {
        layout: vertical;
        padding: 0 1;
    }
    #summary-banner {
        height: 3;
        content-align: left middle;
        padding: 0 1;
        margin: 1 0;
        border: round $accent;
        background: $surface;
    }
    #summary-banner.recording {
        border: round $error;
        background: #2c1215;
    }
    .section-title {
        height: 1;
        margin-top: 1;
        color: $text-muted;
        text-style: bold;
    }
    DataTable {
        height: auto;
        max-height: 12;
        border: round $panel-lighten-2;
    }
    #last-msg {
        height: 2;
        margin-top: 1;
        color: $text-muted;
    }
    """

    BINDINGS = [
        Binding("r", "toggle_recording", "Start/Stop Recording", priority=True),
        Binding("q", "quit", "Quit"),
    ]

    def __init__(
        self,
        controller: Any | None = None,
        url: str | None = None,
        poll_interval_s: float = 0.5,
    ) -> None:
        super().__init__()
        if controller is None and not url:
            raise ValueError("Pass either 'controller' or 'url' to CamBridgeTUI.")
        self._controller = controller
        self._url = url.rstrip("/") if url else None
        self._poll_interval_s = poll_interval_s
        self._is_recording = False
        self._last_snapshot: dict[str, Any] | None = None

    def compose(self) -> ComposeResult:
        yield Header(show_clock=True)
        with Vertical():
            yield Static("Connecting to CamBridge...", id="summary-banner")
            yield Static("Machines & Clock Sync", classes="section-title")
            yield DataTable(id="machines-table")
            yield Static("Cameras", classes="section-title")
            yield DataTable(id="cameras-table")
            yield Static("ROS 2 Bridge & Topics", classes="section-title")
            yield DataTable(id="ros2-table")
            yield Static("", id="last-msg")
        yield Footer()

    def on_mount(self) -> None:
        m_tbl = self.query_one("#machines-table", DataTable)
        m_tbl.add_columns("Machine", "Role", "OS", "Status", "Clock Skew", "RTT", "Storage")

        c_tbl = self.query_one("#cameras-table", DataTable)
        c_tbl.add_columns(
            "Camera", "Machine", "Status", "FPS", "Frames", "Drop %", "Rate", "Reconn", "Topic"
        )

        r_tbl = self.query_one("#ros2-table", DataTable)
        r_tbl.add_columns("Topic", "Type", "Pubs", "Rate", "Status")

        self.set_interval(self._poll_interval_s, self._refresh_telemetry)
        self.call_later(self._refresh_telemetry)

    def _http_json(self, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
        assert self._url is not None
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(
            f"{self._url}{path}",
            data=data,
            method=method,
            headers={"Content-Type": "application/json"} if data is not None else {},
        )
        with urllib.request.urlopen(req, timeout=3.0) as resp:
            return json.loads(resp.read().decode("utf-8"))

    async def _fetch_snapshot(self) -> dict[str, Any]:
        if self._controller is not None:
            return self._controller.get_snapshot()
        return await asyncio.to_thread(self._http_json, "GET", "/api/status")

    async def _refresh_telemetry(self) -> None:
        try:
            snap = await self._fetch_snapshot()
            self._last_snapshot = snap
            self._render_snapshot(snap)
        except Exception as exc:
            banner = self.query_one("#summary-banner", Static)
            banner.update(f"[yellow]Disconnected:[/yellow] {exc}")

    def _render_snapshot(self, snap: dict[str, Any]) -> None:
        rec = snap.get("recording", {})
        clk = snap.get("clock", {})
        self._is_recording = bool(rec.get("active", False))

        banner = self.query_one("#summary-banner", Static)
        banner.set_class(self._is_recording, "recording")

        mode = snap.get("mode", "standalone")
        skew = float(clk.get("offset_ms", 0.0))
        clk_status = clk.get("status", "ok")
        clk_color = (
            "red" if clk_status == "error" else "yellow" if clk_status == "warn" else "green"
        )

        mp = rec.get("merge_progress")
        if self._is_recording:
            segs = int(rec.get("segments_saved", 0))
            seg_txt = f" | {segs} segs saved" if segs > 0 else ""
            rec_txt = (
                f"[bold red]● REC[/bold red] {rec.get('session_id') or ''} "
                f"({float(rec.get('elapsed_s', 0.0)):.1f}s | "
                f"{rec.get('frames_written', 0)} frames{seg_txt})"
            )
        elif isinstance(mp, dict) and mp.get("active"):
            rec_txt = (
                f"[bold cyan]⏳ {mp.get('detail', 'Merging...')} "
                f"({float(mp.get('pct', 0.0)):.1f}%)[/bold cyan]"
            )
        else:
            rec_txt = "[green]IDLE[/green] — press [bold]r[/bold] to start synchronized recording"

        st = snap.get("storage") or {}
        st_color = (
            "red"
            if st.get("status") == "critical" or st.get("alerts")
            else "yellow"
            if st.get("status") == "warn"
            else "green"
        )
        disk_txt = (
            f"[{st_color}]{float(st.get('free_gb', 0.0)):.1f} GB free[/{st_color}]"
            if st.get("available")
            else "-"
        )

        banner.update(
            f"[bold]Mode:[/bold] {mode}   |   "
            f"[bold]Clock:[/bold] [{clk_color}]{skew:+.2f} ms[/{clk_color}]   |   "
            f"[bold]Disk:[/bold] {disk_txt}   |   {rec_txt}"
        )

        # Machines table
        m_tbl = self.query_one("#machines-table", DataTable)
        m_tbl.clear()
        machines = snap.get("machines") or [
            {
                "id": snap.get("machine_id", "local"),
                "role": "camera",
                "os": "local",
                "online": True,
                "clock_offset_ms": skew,
                "rtt_ms": 0.0,
                "storage": st,
                "storage_full": bool(rec.get("storage_full", False)),
            }
        ]
        for m in machines:
            online = bool(m.get("online", True))
            m_st = m.get("storage") if isinstance(m.get("storage"), dict) else None
            if not online or not m_st or not m_st.get("available"):
                st_cell = "-"
            elif m.get("storage_full"):
                st_cell = f"FULL ({float(m_st.get('free_gb', 0.0)):.1f} GB)"
            else:
                st_cell = (
                    f"{float(m_st.get('free_gb', 0.0)):.1f} GB "
                    f"({float(m_st.get('used_pct', 0.0)):.0f}%)"
                )
            m_tbl.add_row(
                str(m.get("id", "-")),
                str(m.get("role", "camera")),
                str(m.get("os", "-")),
                "online" if online else "offline",
                f"{float(m.get('clock_offset_ms', 0.0)):+.2f} ms" if online else "-",
                f"{float(m.get('rtt_ms', 0.0)):.2f} ms" if online else "-",
                st_cell,
            )

        # Cameras table
        c_tbl = self.query_one("#cameras-table", DataTable)
        c_tbl.clear()
        for c in snap.get("cameras", []):
            c_tbl.add_row(
                str(c.get("camera_id", "-")),
                str(c.get("machine_id", "-")),
                str(c.get("status", "-")),
                f"{float(c.get('actual_fps', 0.0)):.1f}/{c.get('target_fps', 0)}",
                str(c.get("frames_captured", 0)),
                f"{float(c.get('drop_rate_pct', 0.0)):.2f}%",
                f"{float(c.get('bandwidth_mbps', 0.0)):.1f} Mbps",
                str(c.get("reconnects", 0)),
                str(c.get("topic", "-")),
            )

        # ROS 2 topics table
        r_tbl = self.query_one("#ros2-table", DataTable)
        r_tbl.clear()
        ros2 = snap.get("ros2", {})
        for t in ros2.get("topics", []):
            if isinstance(t, dict):
                r_tbl.add_row(
                    str(t.get("topic", "-")),
                    str(t.get("msg_type") or "-"),
                    str(t.get("publishers", 0)),
                    f"{float(t.get('hz', 0.0)):.1f} Hz",
                    "active" if t.get("active") else "waiting",
                )
            else:
                r_tbl.add_row(str(t), "-", "0", "0.0 Hz", "waiting")

        alerts = st.get("alerts") or []
        recent = snap.get("recent_sessions") or []
        if alerts:
            msg = "; ".join(str(a) for a in alerts)
            self.query_one("#last-msg", Static).update(f"[bold red]⚠ {msg}[/bold red]")
        elif recent:
            last = recent[0]
            self.query_one("#last-msg", Static).update(
                f"Last session: {last.get('session_id')} — "
                f"{last.get('frames_written', 0)} frames -> "
                f"{last.get('mcap_path') or last.get('session_dir')}"
            )

    async def action_toggle_recording(self) -> None:
        status_line = self.query_one("#last-msg", Static)
        try:
            if self._is_recording:
                if self._controller is not None:
                    res = await asyncio.to_thread(self._controller.stop_recording)
                    summary = res.to_dict() if hasattr(res, "to_dict") else res
                else:
                    resp = await asyncio.to_thread(self._http_json, "POST", "/api/recording/stop")
                    summary = resp.get("summary")
                if summary:
                    status_line.update(
                        f"Saved {summary.get('session_id')}: "
                        f"{summary.get('frames_written', 0)} frames -> "
                        f"{summary.get('mcap_path') or summary.get('session_dir')}"
                    )
            else:
                if self._controller is not None:
                    sid = await asyncio.to_thread(self._controller.start_recording)
                else:
                    resp = await asyncio.to_thread(
                        self._http_json, "POST", "/api/recording/start", {}
                    )
                    sid = resp.get("session_id")
                status_line.update(f"Started recording session: {sid}")
        except Exception as exc:
            status_line.update(f"[red]Recording action failed:[/red] {exc}")
        await self._refresh_telemetry()

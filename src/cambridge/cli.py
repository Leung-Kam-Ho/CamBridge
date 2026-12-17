"""Command-line interface for CamBridge."""

from __future__ import annotations

import json
import logging
import signal
import time
from pathlib import Path

import typer
import uvicorn
from mcap.reader import make_reader
from rich.console import Console
from rich.progress import (
    BarColumn,
    DownloadColumn,
    MofNCompleteColumn,
    Progress,
    ProgressColumn,
    SpinnerColumn,
    Task,
    TaskProgressColumn,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
    TransferSpeedColumn,
)
from rich.table import Table
from rich.text import Text

from cambridge.capture import discover_all_devices
from cambridge.config import (
    CamBridgeConfig,
    CameraConfig,
    MachineConfig,
    default_mock_config,
    load_config,
    save_config,
)
from cambridge.controller import DistributedAgent, LocalAgent, MultiHostOrchestrator
from cambridge.exporter import export_mcap_to_mp4
from cambridge.recorder import clean_mcap_files, expand_mcap_inputs, merge_mcap_files
from cambridge.ros2 import MockROS2Runtime, ROS2BridgeAgent
from cambridge.ui import CamBridgeTUI, create_app

app = typer.Typer(
    name="cambridge",
    help="Cross-platform multi-camera and ROS 2 synchronized MCAP recording system.",
    no_args_is_help=True,
)
console = Console()


def _setup_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )


def _resolve_config(
    config: Path | None,
    mock: int | None,
    output_dir: Path | None = None,
    write_mp4: bool | None = None,
    segment_duration: float | None = None,
) -> CamBridgeConfig:
    if config is not None:
        cfg = load_config(config)
    elif mock is not None:
        cfg = default_mock_config(num_cameras=mock)
    else:
        raise typer.BadParameter("Provide either --config <path.yaml> or --mock <count>.")
    if output_dir is not None:
        cfg.recording.output_dir = str(output_dir)
        for m in cfg.machines:
            m.storage_dir = str(output_dir)
    if write_mp4 is not None:
        cfg.recording.write_mp4 = write_mp4
    if segment_duration is not None:
        cfg.recording.segment_duration_s = segment_duration if segment_duration > 0 else None
    return cfg


@app.command()
def devices(
    include_mock: bool = typer.Option(
        False, "--include-mock", help="Include synthetic mock cameras."
    ),
    as_json: bool = typer.Option(False, "--json", help="Print output as JSON."),
) -> None:
    """Discover connected cameras with persistent hardware IDs."""
    found = discover_all_devices(include_mock=include_mock)
    if as_json:
        typer.echo(json.dumps([d.to_dict() for d in found], indent=2))
        return

    if not found:
        console.print("[yellow]No physical cameras detected.[/yellow] Try --include-mock to test.")
        return

    table = Table(title="Discovered Cameras")
    table.add_column("Backend", style="cyan")
    table.add_column("Name", style="bold")
    table.add_column("Persistent Device ID", style="green")
    table.add_column("Transport")
    table.add_column("Sample Formats", overflow="fold")

    for dev in found:
        fmt_preview = ", ".join(dev.supported_formats[:4])
        if len(dev.supported_formats) > 4:
            fmt_preview += f" (+{len(dev.supported_formats) - 4} more)"
        table.add_row(
            dev.backend,
            dev.name,
            dev.device_id,
            dev.transport_type or "-",
            fmt_preview or "-",
        )
    console.print(table)


@app.command("init-config")
def init_config(
    output: Path = typer.Option(
        Path("configs/cambridge.yaml"), "--output", "-o", help="Output YAML path."
    ),
    mock: int | None = typer.Option(None, "--mock", help="Generate config with N mock cameras."),
    machine_id: str = typer.Option("local", "--machine-id", help="Machine identifier."),
    width: int = typer.Option(1920, "--width", help="Default camera width in px."),
    height: int = typer.Option(1080, "--height", help="Default camera height in px."),
    fps: float = typer.Option(30.0, "--fps", help="Default camera FPS."),
    segment_duration: float = typer.Option(
        60.0,
        "--segment-duration",
        "-s",
        help="Auto-save rolling segment interval in seconds (0 to disable).",
    ),
    port: int = typer.Option(8090, "--port", "-p", help="Default Web UI port."),
    ros2: bool = typer.Option(
        False,
        "--ros2",
        help="Enable ROS 2 Docker bridge + distributed mode + full-rate camera streaming.",
    ),
    ros2_topic: list[str] | None = typer.Option(
        None,
        "--ros2-topic",
        help="ROS 2 topic(s) to monitor and record (repeatable; implies --ros2).",
    ),
    mode: str | None = typer.Option(
        None,
        "--mode",
        help="Recording mode: standalone, distributed, or centralized.",
    ),
) -> None:
    """Generate a starter YAML config from discovered cameras (or mock cameras)."""
    cam_prefix = f"{machine_id}_cam" if machine_id != "local" else "cam"
    if mock is not None:
        cfg = default_mock_config(num_cameras=mock)
        cfg.machines[0].id = machine_id
        for idx, cam in enumerate(cfg.machines[0].cameras):
            cam.id = f"{cam_prefix}_{idx}"
            cam.topic = f"/cam/{cam.id}/compressed"
            cam.camera_info_topic = f"/cam/{cam.id}/camera_info"
            cam.frame_id = f"{cam.id}_optical_frame"
            cam.width = width
            cam.height = height
            cam.fps = fps
    else:
        found = discover_all_devices(include_mock=False)
        if not found:
            console.print(
                "[yellow]No physical cameras found; "
                "generating 3-camera mock config instead.[/yellow]"
            )
            cfg = default_mock_config(num_cameras=3)
            cfg.machines[0].id = machine_id
            for idx, cam in enumerate(cfg.machines[0].cameras):
                cam.id = f"{cam_prefix}_{idx}"
                cam.topic = f"/cam/{cam.id}/compressed"
                cam.camera_info_topic = f"/cam/{cam.id}/camera_info"
                cam.frame_id = f"{cam.id}_optical_frame"
                cam.width = width
                cam.height = height
                cam.fps = fps
        else:
            cameras = [
                CameraConfig(
                    id=f"{cam_prefix}_{idx}",
                    name=dev.name,
                    backend=dev.backend,  # type: ignore[arg-type]
                    device_id=dev.device_id,
                    width=width,
                    height=height,
                    fps=fps,
                    pixel_format="mjpeg",
                )
                for idx, dev in enumerate(found)
            ]
            cfg = CamBridgeConfig(
                machines=[MachineConfig(id=machine_id, cameras=cameras)],
            )

    enable_ros2 = ros2 or bool(ros2_topic)
    if enable_ros2:
        cfg.ros2.enabled = True
        cfg.ros2.topics = list(ros2_topic) if ros2_topic else ["/joint_states", "/imu/data", "/tf"]
        cfg.transport.publish_full_stream = True
        cfg.recording.mode = (mode or "distributed")  # type: ignore[assignment]
    elif mode is not None:
        cfg.recording.mode = mode  # type: ignore[assignment]

    cfg.recording.segment_duration_s = segment_duration if segment_duration > 0 else None
    cfg.ui.port = port
    save_config(cfg, output)
    console.print(
        f"[green]Wrote configuration to[/green] {output} "
        f"({len(cfg.machines[0].cameras)} cameras @ {width}x{height}@{fps:.0f}fps, "
        f"mode={cfg.recording.mode}, segment_duration_s={cfg.recording.segment_duration_s}, "
        f"ros2={cfg.ros2.enabled}, port={port})"
    )
    if enable_ros2:
        container_cfg = (
            f"/workspace/configs/{output.name}"
            if output.parent.name == "configs"
            else f"/workspace/configs/{output.name}"
        )
        console.print(
            "\n[bold]Next steps (macOS host + ROS 2 Docker):[/bold]\n"
            f"  1) Host  : uv run cambridge ctl --config {output} "
            f"--with-local-agent {machine_id} --port {port}\n"
            f"  2) Docker: CAMBRIDGE_CONFIG={container_cfg} "
            "docker compose -f docker/docker-compose.yml "
            "-f docker/docker-compose.macos.yml up --build"
        )


@app.command()
def run(
    config: Path | None = typer.Option(
        None, "--config", "-c", help="Path to cambridge YAML config."
    ),
    mock: int | None = typer.Option(None, "--mock", help="Run with N synthetic mock cameras."),
    machine: str | None = typer.Option(None, "--machine", "-m", help="Machine ID from config."),
    host: str | None = typer.Option(None, "--host", help="Override Web UI bind host."),
    port: int | None = typer.Option(None, "--port", "-p", help="Override Web UI port."),
    output_dir: Path | None = typer.Option(
        None, "--output-dir", help="Override recording output dir."
    ),
    write_mp4: bool | None = typer.Option(
        None, "--write-mp4/--no-write-mp4", help="Also write standalone MP4 + timestamps.jsonl."
    ),
    segment_duration: float | None = typer.Option(
        None,
        "--segment-duration",
        "-s",
        help="Auto-save rolling segment interval in seconds (e.g. 60 or 300) for crash safety.",
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
) -> None:
    """Start cameras and launch the CamBridge Web UI dashboard."""
    _setup_logging(verbose)
    cfg = _resolve_config(
        config=config,
        mock=mock,
        output_dir=output_dir,
        write_mp4=write_mp4,
        segment_duration=segment_duration,
    )
    bind_host = host or cfg.ui.host
    bind_port = port or cfg.ui.port

    web_app = create_app(config=cfg, machine_id=machine)
    console.print(
        f"[bold green]CamBridge Web UI[/bold green] listening at "
        f"[link=http://{bind_host}:{bind_port}]http://{bind_host}:{bind_port}[/link]"
    )
    uvicorn.run(
        web_app, host=bind_host, port=bind_port, log_level="warning" if not verbose else "info"
    )


@app.command()
def record(
    config: Path | None = typer.Option(
        None, "--config", "-c", help="Path to cambridge YAML config."
    ),
    mock: int | None = typer.Option(None, "--mock", help="Record N synthetic mock cameras."),
    machine: str | None = typer.Option(None, "--machine", "-m", help="Machine ID from config."),
    duration: float | None = typer.Option(
        None, "--duration", "-d", help="Recording duration in seconds (omit for Ctrl+C)."
    ),
    session_id: str | None = typer.Option(None, "--session-id", help="Explicit session ID."),
    output_dir: Path | None = typer.Option(
        None, "--output-dir", help="Override recording output dir."
    ),
    write_mp4: bool | None = typer.Option(
        None, "--write-mp4/--no-write-mp4", help="Also write standalone MP4 + timestamps.jsonl."
    ),
    segment_duration: float | None = typer.Option(
        None,
        "--segment-duration",
        "-s",
        help="Auto-save rolling segment interval in seconds (e.g. 60 or 300) for crash safety.",
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
) -> None:
    """Record synchronized multi-camera streams headlessly from the CLI."""
    _setup_logging(verbose)
    cfg = _resolve_config(
        config=config,
        mock=mock,
        output_dir=output_dir,
        write_mp4=write_mp4,
        segment_duration=segment_duration,
    )
    agent = LocalAgent(cfg, machine_id=machine)

    stop_requested = False

    def _on_sig(_signum: int, _frame: object) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, _on_sig)
    signal.signal(signal.SIGTERM, _on_sig)

    agent.start()
    try:
        # Give cameras a brief moment to deliver initial frames
        time.sleep(0.25)
        sid = agent.start_recording(session_id=session_id)
        console.print(
            f"[bold red]Recording[/bold red] session [cyan]{sid}[/cyan] -> "
            f"{agent.machine.storage_dir or cfg.recording.output_dir}"
        )
        start_t = time.monotonic()
        while not stop_requested:
            if duration is not None and (time.monotonic() - start_t) >= duration:
                break
            time.sleep(0.1)
        summary = agent.stop_recording()
        if summary is not None:
            console.print(
                f"[green]Saved[/green] {summary.frames_written} frames "
                f"(dropped: {summary.frames_dropped}) in {summary.duration_s:.2f}s"
            )
            if summary.mcap_path:
                console.print(f"  MCAP      : {summary.mcap_path}")
            for vid in summary.mp4_paths:
                console.print(f"  Video     : {vid}")
            if summary.timestamps_path:
                console.print(f"  Timestamps: {summary.timestamps_path}")
    finally:
        agent.stop()


class _AdaptiveCountColumn(ProgressColumn):
    """Show bytes + throughput for byte tasks and M/N count for message/frame tasks."""

    def __init__(self) -> None:
        super().__init__()
        self._m_of_n = MofNCompleteColumn()
        self._download = DownloadColumn()
        self._speed = TransferSpeedColumn()

    def render(self, task: Task) -> Text:
        if task.fields.get("unit") == "bytes":
            dl = self._download.render(task)
            spd = self._speed.render(task)
            return Text.assemble(dl, (" • ", "dim"), spd)
        return self._m_of_n.render(task)


@app.command()
def merge(
    output: Path = typer.Argument(..., help="Destination merged .mcap path."),
    inputs: list[Path] = typer.Argument(
        ..., help="Input .mcap file(s) or folder(s) containing .mcap segments."
    ),
    compression: str = typer.Option("none", "--compression", help="none, lz4, or zstd"),
    workers: int | None = typer.Option(
        None,
        "--workers",
        "-w",
        help="Parallel worker processes (default: auto up to 8 CPU cores; 1 for single-process).",
    ),
    temp_dir: Path | None = typer.Option(
        None,
        "--temp-dir",
        help="Directory for temporary parallel chunk files (safe on exFAT external drives).",
    ),
    skip_corrupted: bool = typer.Option(
        False,
        "--skip-corrupted",
        help="Skip empty or corrupted/truncated MCAP files instead of aborting the merge.",
    ),
) -> None:
    """Merge multiple MCAP files (or all .mcap files in folder(s), sorted by name)."""
    resolved_inputs = expand_mcap_inputs(list(inputs), exclude=output)
    if not resolved_inputs:
        raise typer.BadParameter("No input .mcap files found in the given paths.")
    console.print(f"Merging [bold]{len(resolved_inputs)}[/bold] MCAP file(s) sorted by name:")
    for p in resolved_inputs:
        console.print(f"  + {p}")
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        _AdaptiveCountColumn(),
        TaskProgressColumn(),
        TextColumn("•"),
        TimeElapsedColumn(),
        TextColumn("ETA"),
        TimeRemainingColumn(),
        console=console,
    ) as progress:
        merge_task_id = progress.add_task("Merging MCAP", total=None, unit="msgs")
        write_task_id: int | None = None

        def _on_merge_progress(done: int, total: int) -> None:
            progress.update(merge_task_id, total=total or None, completed=done)

        def _on_write_progress(written: int, total: int) -> None:
            nonlocal write_task_id
            if write_task_id is None:
                write_task_id = progress.add_task(
                    f"Writing {output.name}",
                    total=total or None,
                    completed=written,
                    unit="bytes",
                )
            else:
                progress.update(write_task_id, total=total or None, completed=written)

        try:
            summary = merge_mcap_files(
                resolved_inputs,
                output,
                compression=compression,
                workers=workers,
                temp_dir=temp_dir,
                on_progress=_on_merge_progress,
                on_write_progress=_on_write_progress,
                skip_corrupted=skip_corrupted,
            )
        except RuntimeError as exc:
            progress.stop()
            console.print(f"[bold red]Merge failed:[/bold red] {exc}")
            if not skip_corrupted:
                console.print(
                    "[dim]Tip: run 'cambridge clean <folder>' to recover/remove broken files, "
                    "or pass '--skip-corrupted'.[/dim]"
                )
            raise typer.Exit(code=1) from None
    skipped = summary.get("skipped_files") or []
    if skipped:
        console.print(f"[yellow]Skipped {len(skipped)} corrupted/empty MCAP file(s):[/yellow]")
        for item in skipped:
            console.print(f"  - {item['path']} ({item['status']}: {item['error']})")
    console.print(
        f"[green]Merged[/green] {summary['total_messages']} messages into {summary['output_path']} "
        f"(workers={summary['workers']})"
    )
    for topic, count in summary["topic_counts"].items():
        console.print(f"  {topic}: {count} messages")


@app.command()
def clean(
    inputs: list[Path] = typer.Argument(
        ..., help="Input .mcap file(s) or folder(s) to scan and clean."
    ),
    recover: bool = typer.Option(
        True,
        "--recover/--no-recover",
        help="Attempt to repair truncated MCAP files in-place if valid messages can be salvaged.",
    ),
    delete: bool = typer.Option(
        True,
        "--delete/--no-delete",
        help="Delete empty (0-byte) or unrecoverable MCAP files.",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Preview what would be repaired or deleted without modifying any files.",
    ),
    compression: str = typer.Option(
        "none", "--compression", help="Compression for repaired MCAP files: none, lz4, or zstd."
    ),
) -> None:
    """Scan MCAP recordings to repair truncated segments and remove empty/unrecoverable files."""
    resolved_inputs = expand_mcap_inputs(list(inputs))
    if not resolved_inputs:
        raise typer.BadParameter("No input .mcap files found in the given paths.")

    report = clean_mcap_files(
        resolved_inputs,
        recover=recover,
        delete_unrecoverable=delete,
        dry_run=dry_run,
        compression=compression,
    )
    prefix = "[DRY RUN] " if dry_run else ""
    console.print(
        f"{prefix}Scanned [bold]{report['total_scanned']}[/bold] MCAP file(s): "
        f"[green]{report['valid_count']} valid[/green], "
        f"[cyan]{len(report['repaired'])} repaired[/cyan], "
        f"[yellow]{len(report['deleted'])} deleted[/yellow], "
        f"[red]{len(report['unrecoverable'])} unrecoverable[/red]"
    )
    for item in report["repaired"]:
        verb = "Would recover" if dry_run else "Recovered"
        console.print(
            f"  [cyan]{verb}[/cyan] {item['path']} ({item['messages']} messages salvaged)"
        )
    for item in report["deleted"]:
        verb = "Would delete" if dry_run else "Deleted"
        console.print(
            f"  [yellow]{verb}[/yellow] {item['path']} "
            f"({item['size_bytes']} bytes; {item['reason']})"
        )
    for item in report["unrecoverable"]:
        console.print(
            f"  [red]Unrecoverable[/red] {item['path']} "
            f"({item['size_bytes']} bytes; {item['reason']})"
        )


@app.command()
def inspect(
    mcap_file: Path = typer.Argument(..., help="Path to an .mcap file to inspect."),
) -> None:
    """Inspect topics, schemas, timestamps, and metadata in an MCAP recording."""
    with mcap_file.open("rb") as f:
        reader = make_reader(f)
        summary = reader.get_summary()
        header = reader.get_header()

        console.print(
            f"[bold]MCAP File:[/bold] {mcap_file}  "
            f"(profile={header.profile}, library={header.library})"
        )
        if summary is None or summary.statistics is None:
            console.print("[yellow]No summary section found in MCAP file.[/yellow]")
            return

        stats = summary.statistics
        dur_s = (stats.message_end_time - stats.message_start_time) / 1e9
        console.print(
            f"Messages: [bold]{stats.message_count}[/bold] | "
            f"Duration: [bold]{dur_s:.3f}s[/bold] | "
            f"Channels: [bold]{stats.channel_count}[/bold]"
        )

        table = Table(title="Channels")
        table.add_column("ID")
        table.add_column("Topic", style="cyan")
        table.add_column("Schema", style="green")
        table.add_column("Encoding")
        table.add_column("Count", justify="right")

        for ch_id, ch in sorted(summary.channels.items()):
            schema = summary.schemas.get(ch.schema_id)
            cnt = stats.channel_message_counts.get(ch_id, 0)
            table.add_row(
                str(ch_id),
                ch.topic,
                schema.name if schema else "-",
                ch.message_encoding,
                str(cnt),
            )
        console.print(table)


@app.command()
def agent(
    config: Path = typer.Option(..., "--config", "-c", help="Path to cambridge YAML config."),
    machine: str = typer.Option(..., "--machine", "-m", help="Machine ID to run on this host."),
    connect: list[str] | None = typer.Option(
        None, "--connect", help="Zenoh controller endpoint(s), e.g. tcp/192.168.1.10:7447."
    ),
    full_stream: bool | None = typer.Option(
        None,
        "--full-stream/--no-full-stream",
        help="Publish full-rate compressed frames over Zenoh (for live ROS 2 bridge).",
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
) -> None:
    """Run a headless host camera agent connected to a central CamBridge controller."""
    _setup_logging(verbose)
    cfg = load_config(config)
    dist_agent = DistributedAgent(
        config=cfg,
        machine_id=machine,
        connect=connect,
        publish_full_stream=full_stream,
    )

    stop_requested = False

    def _on_sig(_signum: int, _frame: object) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, _on_sig)
    signal.signal(signal.SIGTERM, _on_sig)

    dist_agent.start()
    console.print(
        f"[bold green]CamBridge Agent[/bold green] [cyan]{machine}[/cyan] online "
        f"(cameras={dist_agent.local_agent.camera_ids}, connect={dist_agent._connect})"
    )
    try:
        while not stop_requested:
            time.sleep(0.2)
    finally:
        dist_agent.stop()
        console.print(f"[yellow]Agent {machine} stopped.[/yellow]")


@app.command()
def ctl(
    config: Path = typer.Option(..., "--config", "-c", help="Path to cambridge YAML config."),
    with_local_agent: str | None = typer.Option(
        None,
        "--with-local-agent",
        "-l",
        help="Also run an in-process camera agent for this machine ID (e.g. pc1).",
    ),
    listen: list[str] | None = typer.Option(
        None, "--listen", help="Zenoh router listen endpoint(s), e.g. tcp/0.0.0.0:7447."
    ),
    host: str | None = typer.Option(None, "--host", help="Override Web UI bind host."),
    port: int | None = typer.Option(None, "--port", "-p", help="Override Web UI port."),
    output_dir: Path | None = typer.Option(
        None, "--output-dir", help="Override merged recording output directory."
    ),
    segment_duration: float | None = typer.Option(
        None,
        "--segment-duration",
        "-s",
        help="Auto-save rolling segment interval in seconds (e.g. 60 or 300) across all hosts.",
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
) -> None:
    """Run the multi-PC Zenoh controller + Web UI dashboard."""
    _setup_logging(verbose)
    cfg = load_config(config)
    if output_dir is not None:
        cfg.recording.output_dir = str(output_dir)
    if segment_duration is not None:
        cfg.recording.segment_duration_s = segment_duration if segment_duration > 0 else None

    orchestrator = MultiHostOrchestrator(
        config=cfg,
        listen=listen,
        local_machine_id=with_local_agent,
    )
    web_app = create_app(cfg, orchestrator=orchestrator)

    bind_host = host or cfg.ui.host
    bind_port = port or cfg.ui.port
    orchestrator.start()
    console.print(
        f"[bold green]CamBridge Controller[/bold green] "
        f"Zenoh={orchestrator._listen} | "
        f"Web UI=[link=http://{bind_host}:{bind_port}]http://{bind_host}:{bind_port}[/link]"
    )
    try:
        uvicorn.run(
            web_app,
            host=bind_host,
            port=bind_port,
            log_level="warning" if not verbose else "info",
        )
    finally:
        orchestrator.stop()


@app.command("ros2-bridge")
def ros2_bridge(
    config: Path = typer.Option(..., "--config", "-c", help="Path to cambridge YAML config."),
    connect: list[str] | None = typer.Option(
        None,
        "--connect",
        help="Zenoh controller endpoint(s), e.g. tcp/host.docker.internal:7447.",
    ),
    bridge_id: str | None = typer.Option(
        None, "--bridge-id", help="Override ROS 2 bridge agent ID."
    ),
    mock_ros2: bool = typer.Option(
        False,
        "--mock-ros2",
        help="Use synthetic MockROS2Runtime instead of rclpy (for testing without ROS 2).",
    ),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
) -> None:
    """Run the ROS 2 Zenoh->CompressedImage bridge, topic monitor, and MCAP bag recorder."""
    _setup_logging(verbose)
    cfg = load_config(config)
    runtime = MockROS2Runtime(monitored_topics=cfg.ros2.topics) if mock_ros2 else None
    bridge = ROS2BridgeAgent(
        config=cfg,
        connect=connect,
        bridge_id=bridge_id,
        runtime=runtime,
    )

    stop_requested = False

    def _on_sig(_signum: int, _frame: object) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGINT, _on_sig)
    signal.signal(signal.SIGTERM, _on_sig)

    bridge.start()
    console.print(
        f"[bold green]CamBridge ROS 2 Bridge[/bold green] [cyan]{bridge.bridge_id}[/cyan] online "
        f"(connect={bridge._connect}, topics={cfg.ros2.topics})"
    )
    try:
        while not stop_requested:
            time.sleep(0.2)
    finally:
        bridge.stop()
        console.print(f"[yellow]ROS 2 Bridge {bridge.bridge_id} stopped.[/yellow]")


@app.command()
def tui(
    url: str | None = typer.Option(
        None,
        "--url",
        "-u",
        help="Attach to a running CamBridge Web UI / controller (e.g. http://127.0.0.1:8090).",
    ),
    config: Path | None = typer.Option(
        None, "--config", "-c", help="Run embedded standalone cameras from YAML config."
    ),
    mock: int | None = typer.Option(
        None, "--mock", help="Run embedded standalone TUI with N synthetic mock cameras."
    ),
    machine: str | None = typer.Option(None, "--machine", "-m", help="Machine ID from config."),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
) -> None:
    """Launch the interactive Textual TUI for terminal / SSH monitoring and recording."""
    _setup_logging(verbose)
    if url is not None:
        CamBridgeTUI(url=url).run()
        return

    cfg = _resolve_config(config=config, mock=mock)
    local_agent = LocalAgent(cfg, machine_id=machine)
    local_agent.start()
    try:
        CamBridgeTUI(controller=local_agent).run()
    finally:
        local_agent.stop()


@app.command("export-video")
def export_video(
    mcap_file: Path = typer.Argument(..., help="Input .mcap file to render into MP4 video(s)."),
    output: Path | None = typer.Option(
        None,
        "--output",
        "-o",
        help="Destination .mp4 path (defaults to <mcap_stem>.mp4 alongside the MCAP).",
    ),
    fps: float = typer.Option(30.0, "--fps", help="Output video FPS."),
    tile_width: int = typer.Option(
        1920, "--tile-width", help="Width of each camera tile in px (default: 1920)."
    ),
    tile_height: int = typer.Option(
        1080, "--tile-height", help="Height of each camera tile in px (default: 1080)."
    ),
    cols: int | None = typer.Option(
        None, "--cols", help="Number of grid columns per video (auto-selected if omitted)."
    ),
    split: int | None = typer.Option(
        None,
        "--split",
        help=(
            "Split cameras across N synchronized MP4 files. Omit for auto 4K-safe splitting "
            "(e.g. 6x 1080p -> two 3840x2160 MP4s); pass --split 1 to force one file."
        ),
    ),
    per_camera: bool = typer.Option(
        False,
        "--per-camera",
        help="Export one full-resolution MP4 per camera (all synced with the same HUD timestamp).",
    ),
    quality: str = typer.Option(
        "standard",
        "--quality",
        "-q",
        help=(
            "Encoding quality preset: standard, high (visually lossless, ~12 Mbps/1080p tile), "
            "or lossless (bit-exact H.264 CRF 0)."
        ),
    ),
    workers: int | None = typer.Option(
        None,
        "--workers",
        "-w",
        help="Parallel worker processes (default: auto up to 8 CPU cores; 1 for single-process).",
    ),
    temp_dir: Path | None = typer.Option(
        None,
        "--temp-dir",
        help="Directory for temporary parallel video chunks (safe on exFAT external drives).",
    ),
    no_labels: bool = typer.Option(
        False, "--no-labels", help="Hide topic label bars at the top of each camera tile."
    ),
) -> None:
    """Combine cameras in an MCAP into synchronized 1080p/4K MP4(s) with UTC & ROS 2 HUD."""
    quality_norm = quality.strip().lower()
    if quality_norm not in ("standard", "high", "lossless"):
        raise typer.BadParameter("Quality must be one of: standard, high, lossless.")
    out_path = output or mcap_file.with_suffix(".mp4")
    console.print(
        f"Rendering [cyan]{mcap_file}[/cyan] -> [green]{out_path}[/green] (quality={quality_norm})"
    )
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        TaskProgressColumn(),
        TextColumn("•"),
        TimeElapsedColumn(),
        TextColumn("ETA"),
        TimeRemainingColumn(),
        console=console,
    ) as progress:
        task_id = progress.add_task("Exporting MP4", total=None)

        def _update(done: int, total: int) -> None:
            progress.update(task_id, total=total, completed=done)

        res = export_mcap_to_mp4(
            mcap_path=mcap_file,
            output_path=out_path,
            fps=fps,
            tile_width=tile_width,
            tile_height=tile_height,
            cols=cols,
            split=split,
            per_camera=per_camera,
            show_tile_labels=not no_labels,
            quality=quality_norm,
            workers=workers,
            temp_dir=temp_dir,
            on_progress=_update,
        )
    console.print(
        f"[bold green]Exported[/bold green] {len(res['outputs'])} file(s) "
        f"({res['frames_encoded']} frames @ {res['fps']}fps, {res['duration_s']}s, "
        f"quality={res['quality']}, workers={res['workers']}):"
    )
    for item in res["outputs"]:
        console.print(
            f"  [green]{item['path']}[/green] ({item['width']}x{item['height']}) -> "
            f"{', '.join(item['cameras'])}"
        )
    if res["ros2_topics"]:
        console.print(f"  ROS 2 HUD  : {', '.join(res['ros2_topics'])}")


if __name__ == "__main__":
    app()

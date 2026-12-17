"""Pydantic YAML configuration models for CamBridge."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field, model_validator

PixelFormat = Literal["mjpeg", "h264", "auto"]
BackendType = Literal["auto", "avfoundation", "v4l2", "mock"]
RecordingMode = Literal["standalone", "distributed", "centralized"]
McapCompression = Literal["none", "lz4", "zstd"]


class CameraConfig(BaseModel):
    """Configuration for a single camera feed."""

    id: str = Field(..., min_length=1, pattern=r"^[a-zA-Z0-9_\-]+$")
    name: str | None = None
    backend: BackendType = "auto"
    device_id: str | None = Field(
        default=None,
        description=(
            "Persistent hardware identifier: macOS AVFoundation uniqueID, "
            "Linux /dev/v4l/by-id/... or /dev/v4l/by-path/... or /dev/videoN, "
            "or mock://0."
        ),
    )
    device_name_match: str | None = Field(
        default=None,
        description="Optional case-insensitive substring match against camera display name.",
    )
    width: int = Field(default=1920, ge=160, le=7680)
    height: int = Field(default=1080, ge=120, le=4320)
    fps: float = Field(default=30.0, gt=0.0, le=240.0)
    pixel_format: PixelFormat = "mjpeg"
    jpeg_quality: int = Field(default=85, ge=10, le=100)
    h264_bitrate: int = Field(default=8_000_000, ge=500_000, le=100_000_000)
    topic: str | None = None
    camera_info_topic: str | None = None
    calibration_file: str | None = None
    frame_id: str | None = None
    enabled: bool = True

    @model_validator(mode="after")
    def _populate_defaults(self) -> CameraConfig:
        if self.name is None:
            self.name = self.id
        if self.topic is None:
            self.topic = f"/cam/{self.id}/compressed"
        if self.camera_info_topic is None:
            self.camera_info_topic = f"/cam/{self.id}/camera_info"
        if self.frame_id is None:
            self.frame_id = f"{self.id}_optical_frame"
        return self


class MachineConfig(BaseModel):
    """Configuration for a capture host machine (local or remote)."""

    id: str = Field(..., min_length=1, pattern=r"^[a-zA-Z0-9_\-]+$")
    host: str = "127.0.0.1"
    storage_dir: str = "./recordings"
    cameras: list[CameraConfig] = Field(default_factory=list)


class RecordingConfig(BaseModel):
    """Recording mode and output settings."""

    mode: RecordingMode = "standalone"
    output_dir: str = "./recordings"
    write_mcap: bool = True
    write_mp4: bool = False
    mcap_compression: McapCompression = "none"
    segment_duration_s: float | None = Field(
        default=None,
        gt=0.0,
        description=(
            "Auto-save rolling segment interval in seconds (e.g. 60 or 300). "
            "Each completed segment is cleanly flushed and finalized on disk for crash safety. "
            "Omit or set null for a single continuous file."
        ),
    )
    min_free_gb: float = Field(
        default=2.0,
        ge=0.0,
        description=(
            "Minimum free disk space reserve in GiB. When a machine drops below this threshold "
            "during recording, it cleanly finalizes its active segment and stops recording on "
            "that machine only (other machines keep recording). Set 0 to disable."
        ),
    )
    warn_free_gb: float = Field(
        default=20.0,
        ge=0.0,
        description="Free disk space threshold in GiB for showing a yellow storage warning.",
    )


class ROS2Config(BaseModel):
    """ROS 2 bridge and topic recording configuration."""

    enabled: bool = False
    bridge_id: str = "ros2_bridge"
    domain_id: int = 0
    topics: list[str] = Field(default_factory=list)
    record_bridged_cameras: bool = False
    storage_dir: str = "./recordings"
    qos_best_effort: bool = True


class ClockConfig(BaseModel):
    """Clock synchronization health alert thresholds."""

    warn_offset_ms: float = 2.0
    error_offset_ms: float = 10.0


class WatchdogConfig(BaseModel):
    """Automatic camera disconnect/stall recovery settings."""

    enabled: bool = True
    stall_timeout_s: float = Field(default=3.0, gt=0.2, le=60.0)
    reconnect_interval_s: float = Field(default=2.0, gt=0.1, le=60.0)


class UIConfig(BaseModel):
    """Web UI server settings."""

    host: str = "127.0.0.1"
    port: int = 8080
    preview_max_fps: float = Field(default=15.0, gt=0.0, le=60.0)


class TransportConfig(BaseModel):
    """Zenoh transport and multi-PC orchestration settings."""

    namespace: str = "cambridge"
    listen: list[str] = Field(default_factory=lambda: ["tcp/0.0.0.0:7447"])
    connect: list[str] = Field(default_factory=list)
    publish_full_stream: bool = False
    start_barrier_ms: int = Field(default=250, ge=0, le=5000)
    auto_merge: bool = True
    apply_clock_offset_on_merge: bool = False
    heartbeat_interval_s: float = Field(default=0.5, gt=0.05, le=10.0)
    clock_probe_interval_s: float = Field(default=2.0, gt=0.2, le=60.0)


class CamBridgeConfig(BaseModel):
    """Root configuration for CamBridge."""

    session_prefix: str = "session"
    recording: RecordingConfig = Field(default_factory=RecordingConfig)
    ui: UIConfig = Field(default_factory=UIConfig)
    clock: ClockConfig = Field(default_factory=ClockConfig)
    watchdog: WatchdogConfig = Field(default_factory=WatchdogConfig)
    ros2: ROS2Config = Field(default_factory=ROS2Config)
    transport: TransportConfig = Field(default_factory=TransportConfig)
    machines: list[MachineConfig] = Field(default_factory=list)

    @model_validator(mode="after")
    def _validate_unique_ids(self) -> CamBridgeConfig:
        machine_ids: set[str] = set()
        cam_ids: set[str] = set()
        for machine in self.machines:
            if machine.id in machine_ids:
                raise ValueError(f"Duplicate machine id: {machine.id}")
            machine_ids.add(machine.id)
            for cam in machine.cameras:
                if cam.id in cam_ids:
                    raise ValueError(f"Duplicate camera id: {cam.id}")
                cam_ids.add(cam.id)
        return self

    def get_machine(self, machine_id: str | None = None) -> MachineConfig:
        """Return the matching machine config (or the first machine if None)."""
        if not self.machines:
            raise ValueError("Configuration defines no machines.")
        if machine_id is None:
            return self.machines[0]
        for machine in self.machines:
            if machine.id == machine_id:
                return machine
        raise KeyError(f"Machine '{machine_id}' not found in configuration.")

    def enabled_cameras(self, machine_id: str | None = None) -> list[CameraConfig]:
        """Return enabled cameras for a specific machine (or all machines if None)."""
        if machine_id is not None:
            return [c for c in self.get_machine(machine_id).cameras if c.enabled]
        return [c for m in self.machines for c in m.cameras if c.enabled]


def _parse_dotenv(path: Path) -> dict[str, str]:
    """Parse simple KEY=VALUE entries from a .env file without mutating os.environ."""
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return values

    for raw_line in lines:
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        key, sep, val = line.partition("=")
        if not sep:
            continue
        key = key.strip()
        val = val.strip()
        if not key:
            continue
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        elif " #" in val:
            val = val.split(" #", 1)[0].strip()
        values[key] = val
    return values


def _discover_dotenv(cfg_path: Path, env_file: str | Path | None) -> dict[str, str]:
    if env_file is not None:
        return _parse_dotenv(Path(env_file))
    candidates = [
        cfg_path.parent / ".env",
        cfg_path.parent.parent / ".env",
        Path.cwd() / ".env",
    ]
    seen: set[Path] = set()
    for candidate in candidates:
        resolved = candidate.resolve()
        if resolved in seen:
            continue
        seen.add(resolved)
        if candidate.is_file():
            return _parse_dotenv(candidate)
    return {}


def load_config(
    path: str | Path,
    *,
    env_file: str | Path | None = None,
    apply_env_overrides: bool = True,
) -> CamBridgeConfig:
    """Load and validate a YAML configuration file, applying optional .env storage overrides.

    Precedence (highest to lowest):
      1. Process env vars (`CAMBRIDGE_STORAGE_DIR`, `CAMBRIDGE_ROS2_STORAGE_DIR`, `ZENOH_CONNECT`)
      2. `.env` file (beside config, repo root, or current working directory)
      3. Values in the YAML file
    """
    cfg_path = Path(path)
    with cfg_path.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}
    cfg = CamBridgeConfig.model_validate(raw)

    if apply_env_overrides:
        dotenv_vals = _discover_dotenv(cfg_path, env_file)

        def _get_env(name: str, *, expand_path: bool = False) -> str | None:
            val = os.environ.get(name)
            if val is None:
                val = dotenv_vals.get(name)
            if val is None:
                return None
            stripped = val.strip()
            if not stripped:
                return None
            return os.path.expanduser(stripped) if expand_path else stripped

        storage_dir = _get_env("CAMBRIDGE_STORAGE_DIR", expand_path=True)
        if storage_dir:
            cfg.recording.output_dir = storage_dir
            cfg.ros2.storage_dir = storage_dir
            for machine in cfg.machines:
                machine.storage_dir = storage_dir

        ros2_storage_dir = _get_env("CAMBRIDGE_ROS2_STORAGE_DIR", expand_path=True)
        if ros2_storage_dir:
            cfg.ros2.storage_dir = ros2_storage_dir

        zenoh_connect = _get_env("ZENOH_CONNECT")
        if zenoh_connect:
            endpoints = [ep.strip() for ep in zenoh_connect.split(",") if ep.strip()]
            if endpoints:
                cfg.transport.connect = endpoints

    return cfg


def save_config(config: CamBridgeConfig, path: str | Path) -> None:
    """Write a CamBridgeConfig to YAML."""
    cfg_path = Path(path)
    cfg_path.parent.mkdir(parents=True, exist_ok=True)
    with cfg_path.open("w", encoding="utf-8") as f:
        yaml.safe_dump(config.model_dump(mode="json"), f, sort_keys=False)


def default_mock_config(num_cameras: int = 3) -> CamBridgeConfig:
    """Create a ready-to-run standalone configuration using synthetic mock cameras."""
    cameras = [
        CameraConfig(
            id=f"cam_{i}",
            name=f"Mock Camera {i}",
            backend="mock",
            device_id=f"mock://{i}",
            width=640,
            height=480,
            fps=30.0,
            pixel_format="mjpeg",
        )
        for i in range(num_cameras)
    ]
    return CamBridgeConfig(
        recording=RecordingConfig(
            mode="standalone",
            output_dir="./recordings",
            write_mcap=True,
            write_mp4=False,
        ),
        machines=[
            MachineConfig(
                id="local",
                host="127.0.0.1",
                storage_dir="./recordings",
                cameras=cameras,
            )
        ],
    )

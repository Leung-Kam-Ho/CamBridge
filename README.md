# CamBridge

**Cross-platform (macOS + Linux) multi-camera and ROS 2 synchronized MCAP recording system.**

CamBridge is built for robotics data collection and multi-camera workflows where standard camera tools break down:

- **USB & CPU limits on a single PC:** Recording 6 USB cameras on one machine saturates USB host controllers and CPU when using OpenCV (which decodes and re-encodes every frame). CamBridge captures **compressed MJPEG / H.264 natively without decoding** and is architected to split cameras across multiple machines (e.g., 3 cameras on PC 1 + 3 cameras on PC 2).
- **Docker on macOS cannot access USB cameras:** Docker Desktop on macOS runs inside a Linux VM without USB passthrough and breaks DDS UDP multicast. CamBridge runs camera capture **natively on macOS (AVFoundation)** and writes standard **ROS 2-compatible `.mcap`** files directly on the host—no ROS 2 or Docker required for standalone recording, and ready to bridge cleanly into ROS 2 Docker containers.
- **Unstable camera indices across reboots:** `/dev/video0` on Linux and integer indices (`0, 1, 2`) on macOS shift when cameras are replugged or machines reboot. CamBridge targets cameras by **persistent hardware IDs** (`AVCaptureDevice.uniqueID` on macOS; `/dev/v4l/by-id/*` or `/dev/v4l/by-path/*` on Linux).
- **Accurate capture timestamps:** Every frame is stamped with hardware/kernel presentation timestamps mapped onto host wall-clock nanoseconds (`CLOCK_REALTIME`) plus monotonic timestamps (`CLOCK_MONOTONIC`) for drop detection.

---

## Features

| Capability | Details |
| :--- | :--- |
| **macOS Native Backend** | Native `AVFoundation` via PyObjC — persistent `uniqueID`, zero-decode MJPEG passthrough (`CMBlockBuffer`) with BGRA→JPEG fallback, and `CMSampleBuffer` hardware PTS mapping. |
| **Linux Native Backend** | Pure-Python `V4L2` (`fcntl.ioctl` + `mmap`) — zero-decode MJPEG/H.264 capture, kernel `dqbuf` timestamps, and `/dev/v4l/by-id` + `/dev/v4l/by-path` persistent targeting. |
| **Hardware-Free Testing** | Built-in `mock` backend generates synchronized multi-camera JPEG streams with a wall-clock sweep bar so you can test recording, UI, and merging without physical cameras. |
| **ROS 2 MCAP (Zero ROS 2 Needed)** | Pure-Python OMG CDR v1 encoder writes standard `ros2`-profile `.mcap` files (`sensor_msgs/msg/CompressedImage`) that open directly in **Foxglove Studio**, **Rerun**, and `ros2 bag play`. |
| **Standalone Video + Timestamps** | Optional zero-reencode `.mp4` per camera + unified `timestamps.jsonl` sidecar with nanosecond timestamps for non-ROS Python / ML / imitation-learning pipelines. |
| **Live Web UI Dashboard** | Lightweight FastAPI dashboard with live multi-camera MJPEG previews, per-camera FPS, drop rate, bandwidth, and one-key (`R`) synchronized Start/Stop recording. |
| **Timestamp-Aligned MCAP Merger** | `cambridge merge` combines multiple MCAP files (e.g., from multiple PCs + ROS 2 bags) into a single time-ordered ROS 2 MCAP with optional per-source clock-offset correction. |

---

## Architecture

```mermaid
flowchart LR
    subgraph Host["Host Machine (macOS AVFoundation or Linux V4L2)"]
        USB["USB Cameras x3"] -->|"Persistent ID + HW PTS"| Agent["CamBridge Capture Agent\n(Zero-decode MJPEG / H.264)"]
        Agent -->|"Non-blocking Queue"| MCAP["ROS 2-compatible .mcap\n(Pure-Python CDR)"]
        Agent -->|"Optional Standalone"| MP4["Per-cam .mp4 +\ntimestamps.jsonl"]
        Agent -->|"MJPEG + WS Telemetry"| UI["Web UI Dashboard\n(http://127.0.0.1:8080)"]
    end

    MCAP --> Merge["cambridge merge\n(Multi-PC / ROS 2 MCAP Merge)"]
    Merge --> Tools["Foxglove Studio / Rerun /\nros2 bag play / Python"]
```

> **Current Status:** **Phase 1 (Single-Machine Standalone Core — macOS & Linux)** is complete and tested. **Phase 2 (Zenoh multi-PC distributed sync & clock-offset monitor)** and **Phase 3 (Docker ROS 2 Jazzy/Humble bridge)** are next on the roadmap.

---

## Requirements & Installation

- **OS:** macOS (Apple Silicon or Intel) or Linux (x86_64 / arm64)
- **Python:** 3.11 – 3.13 (3.12 recommended; pinned via `.python-version`)
- **Package Manager:** [`uv`](https://docs.astral.sh/uv/)

```bash
git clone <your-repo-url> CamBridge
cd CamBridge

# Create virtualenv and install dependencies (platform-specific backends install automatically)
uv sync --extra dev
```

### OS Permissions

- **macOS:** Grant Camera access to your terminal app (Terminal, iTerm2, VS Code, etc.) in **System Settings → Privacy & Security → Camera**.
- **Linux:** Ensure your user is in the `video` group to access `/dev/video*`:
  ```bash
  sudo usermod -aG video "$USER"
  # Log out and back in for group changes to apply
  ```

---

## Quick Start

### 1. Try It Immediately (No Physical Cameras Needed)

Run with 3 synchronized synthetic mock cameras to test the Web UI, live previews, and MCAP recording:

```bash
uv run cambridge run --config configs/standalone_mock.yaml
```

Open **http://127.0.0.1:8080** in your browser and press **`R`** (or click **Start Recording**) to record a synchronized multi-camera session.

---

### 2. Discover Your Real Cameras & Persistent IDs

List all connected cameras with their stable hardware identifiers and supported formats:

```bash
uv run cambridge devices
```

Example output on macOS:

```text
Backend       Name                   Persistent Device ID                  Transport  Sample Formats
avfoundation  USB 4K Camera          0x14200000046d085b                    USB        dmb1 1920x1080@30, dmb1 1280x720@60
avfoundation  Logitech Brio          0x14300000046d085e                    USB        dmb1 1920x1080@30, dmb1 1280x720@60
```

On Linux, `cambridge devices` reports `/dev/v4l/by-id/...` and `/dev/v4l/by-path/...` symlinks automatically (and filters out non-capture metadata `/dev/video*` nodes).

> Add `--include-mock` to include virtual test cameras, or `--json` for machine-readable output.

---

### 3. Generate a Config File

Auto-generate a ready-to-edit YAML config populated with your discovered cameras:

```bash
uv run cambridge init-config -o cambridge.yaml
```

Or copy one of the templates in `configs/`:
- `configs/standalone_mock.yaml` — 3 synthetic cameras
- `configs/standalone_macos.yaml` — 3 USB cameras on macOS (`avfoundation`)
- `configs/standalone_linux.yaml` — 3 USB cameras on Linux (`v4l2`)

---

### 4. Launch the Web UI or Record Headlessly

**Interactive Web UI (live grid preview + telemetry + one-key `R` recording):**

```bash
uv run cambridge run --config cambridge.yaml
# Optional flags: --port 8080 --host 0.0.0.0 --output-dir ./recordings --write-mp4
```

**Headless CLI Recording (great for scripts / SSH / automation):**

```bash
# Record for 10 seconds to both ROS 2 .mcap and standalone .mp4 + timestamps.jsonl
uv run cambridge record --config cambridge.yaml --duration 10 --write-mp4

# Omit --duration to record until Ctrl+C
uv run cambridge record --config cambridge.yaml --session-id episode_001
```

---

### 5. Inspect & Merge MCAP Recordings

Inspect topics, schemas, message counts, and duration of any recorded `.mcap`:

```bash
uv run cambridge inspect recordings/session_20261208_100000/session_20261208_100000_local.mcap
```

Merge multiple MCAP files (for example, recordings from PC 1, PC 2, and a `ros2 bag` recording) into one timestamp-sorted ROS 2 MCAP:

```bash
uv run cambridge merge unified_session.mcap pc1.mcap pc2.mcap ros2_topics.mcap
```

**Playback & Visualization:**
- **Foxglove Studio:** Drag and drop any `.mcap` file directly into [Foxglove](https://foxglove.dev/)—every camera appears as a `sensor_msgs/msg/CompressedImage` topic ready for Image panels.
- **ROS 2:** Play back directly with `ros2 bag play unified_session.mcap` (requires `ros-<distro>-rosbag2-storage-mcap`).

---

## Configuration Reference (`cambridge.yaml`)

```yaml
session_prefix: capture          # Prefix for auto-generated session IDs

recording:
  mode: standalone               # standalone | distributed | centralized
  output_dir: ./recordings       # Root output folder
  write_mcap: true               # Write ROS 2-compatible .mcap (CDR CompressedImage)
  write_mp4: false               # Also write per-camera zero-reencode .mp4 + timestamps.jsonl
  mcap_compression: none         # none | lz4 | zstd ("none" is fastest for MJPEG/H.264)

ui:
  host: 127.0.0.1
  port: 8080
  preview_max_fps: 15.0          # Cap browser preview FPS so UI never slows down recording

machines:
  - id: mac_host                 # Logical machine name (used in filenames & MCAP metadata)
    host: 127.0.0.1
    storage_dir: ./recordings
    cameras:
      - id: cam_left             # Unique camera ID (alphanumeric, _, -)
        name: Left Wrist         # Display name in UI
        backend: auto            # auto | avfoundation | v4l2 | mock
        device_id: "0x1420..."   # Persistent ID from `cambridge devices` (recommended)
        device_name_match: null  # Optional substring fallback if device_id is omitted
        width: 1280
        height: 720
        fps: 30.0
        pixel_format: mjpeg      # mjpeg | h264 | auto
        jpeg_quality: 85         # Used if camera only provides uncompressed frames
        topic: /cam/cam_left/compressed      # Defaults to /cam/<id>/compressed
        frame_id: cam_left_optical_frame     # Defaults to <id>_optical_frame
        enabled: true
```

---

## Output Directory & Data Format

Each recording session creates a folder under `output_dir/<session_id>/`:

```text
recordings/episode_001/
├── episode_001_local.mcap   # Standard ROS 2 MCAP (profile="ros2", encoding="cdr")
├── cam_left.mp4             # (when --write-mp4) Zero-reencode MJPEG/H.264 video
├── cam_right.mp4            # (when --write-mp4)
├── cam_overhead.mp4         # (when --write-mp4)
└── timestamps.jsonl         # (when --write-mp4) Exact per-frame nanosecond timestamps
```

### `timestamps.jsonl` Schema (Standalone / Python ML Workflows)

Each line is a JSON object corresponding to one captured frame:

```json
{
  "camera_id": "cam_left",
  "machine_id": "local",
  "seq": 42,
  "wall_ns": 1735000123456789012,
  "mono_ns": 987654321000,
  "hw_pts_ns": 987654300000,
  "width": 1280,
  "height": 720,
  "codec": "jpeg",
  "bytes": 68412
}
```

### ROS 2 MCAP Format

- **Profile:** `ros2`
- **Schema:** `sensor_msgs/msg/CompressedImage` (`encoding="ros2msg"`)
- **Message Encoding:** `cdr` (OMG CDR v1 little-endian)
- **Timestamps:** `header.stamp`, `log_time`, and `publish_time` all preserve the original host hardware-corrected capture timestamp (`wall_ns`).

---

## Multi-Camera Hardware & Time-Sync Tips

1. **Always use MJPEG (or H.264) for 3+ USB cameras:**
   Uncompressed 1080p@30fps YUYV consumes ~995 Mbps per camera and immediately saturates a USB 2.0/3.0 controller. Hardware **MJPEG** uses ~40–70 Mbps per camera, letting 3 cameras run smoothly per PC.
2. **Spread cameras across physical USB root hubs:**
   On both macOS (Thunderbolt/USB-C ports on opposite sides) and Linux (`lsusb -t`), avoid plugging 3 high-bandwidth cameras into a single cheap unpowered USB 2.0 hub.
3. **Handling identical USB camera models (missing/duplicate serial numbers):**
   Many budget UVC cameras ship with blank or identical USB serial strings, causing `/dev/v4l/by-id/*` collisions on Linux. In that case, copy the **`/dev/v4l/by-path/...`** ID (which binds to the physical USB port) into `device_id`. On macOS, `AVCaptureDevice.uniqueID` already embeds the USB location ID.
4. **Synchronizing clocks across 2 PCs (for multi-PC recording + `cambridge merge`):**
   - Connect PC 1 and PC 2 over wired Gigabit Ethernet.
   - Run **Chrony** on PC 1 as a local reference server (`local stratum 10`) and point PC 2 (Linux or macOS) to sync against PC 1. Typical steady-state LAN clock offset is **0.2–1.5 ms** (less than 1/20th of a 30 fps frame period).

---

## Development & Project Layout

```text
CamBridge/
├── pyproject.toml
├── configs/                        # Example YAML configs (mock, macOS, Linux)
├── src/cambridge/
│   ├── cli.py                      # Typer CLI (devices, init-config, run, record, merge, inspect)
│   ├── config.py                   # Pydantic v2 YAML config models
│   ├── protocol.py                 # CapturedFrame, CameraStats, compact binary packet codec
│   ├── capture/
│   │   ├── avfoundation.py         # Native macOS AVFoundation backend (PyObjC)
│   │   ├── v4l2.py                 # Native Linux V4L2 mmap backend
│   │   └── mock.py                 # Synchronized synthetic test camera backend
│   ├── recorder/
│   │   ├── cdr.py                  # Pure-Python ROS 2 CDR CompressedImage codec
│   │   ├── mcap_writer.py          # ROS 2-compatible MCAP writer
│   │   ├── mp4_writer.py           # Zero-reencode MP4 + timestamps.jsonl writer
│   │   ├── merger.py               # Multi-host timestamp-aligned MCAP merger
│   │   └── session.py              # Non-blocking queue-backed session recorder
│   ├── controller/
│   │   └── local_agent.py          # Local multi-camera manager & rolling telemetry
│   └── ui/
│       ├── server.py               # FastAPI REST + WebSocket + MJPEG preview server
│       └── static/index.html       # Dark-mode Web UI dashboard
└── tests/
```

Run tests and linter:

```bash
uv run pytest -v
uv run ruff check src tests
```

---

## Roadmap

- [x] **Phase 1 — Single-Machine Standalone Core:** Native macOS AVFoundation & Linux V4L2 backends, persistent device discovery, pure-Python ROS 2 MCAP writer, standalone MP4 + JSONL export, MCAP merger, Web UI with live MJPEG preview, and CLI.
- [ ] **Phase 2 — Multi-PC Distributed Sync (Zenoh):** Decoupled headless `cambridge-agent` + central `cambridge-ctl` over Eclipse Zenoh, synchronized `Prepare → Start(t_barrier) → Stop` RPC across LAN, and real-time inter-host clock-offset monitoring.
- [ ] **Phase 3 — ROS 2 Bridge & Docker Setup:** `docker/` setup for ROS 2 Jazzy/Humble on macOS (`host.docker.internal` Zenoh TCP) and Linux, live `sensor_msgs/msg/CompressedImage` publishing with preserved host timestamps, ROS 2 topic monitoring, and Docker VM clock-drift warnings.
- [ ] **Phase 4 — Hardening & Extras:** Optional Textual TUI for headless SSH, USB hot-plug auto-reconnect watchdog, hardware H.264 (VideoToolbox/VAAPI), and `CameraInfo` calibration publishing.

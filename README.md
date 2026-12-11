# CamBridge

Cross-platform (**macOS + Linux**) distributed multi-camera and **ROS 2** synchronized MCAP recording system.

## Key Features
- **Native Zero-Decode Capture:** Persistent hardware targeting via **AVFoundation** (`uniqueID` + hardware PTS + optional VideoToolbox H.264) on macOS and **V4L2** (`/dev/v4l/by-id` & `/dev/v4l/by-path` + kernel timestamps) on Linux.
- **Multi-PC Distributed Sync:** Split 6+ USB cameras across multiple machines (e.g. 3 on macOS + 3 on Linux) over **Eclipse Zenoh** unicast TCP (`:7447`), with 2-phase `Prepare → Start(barrier) → Stop` and automatic chunked `.mcap` pull & timestamp-aligned merge.
- **ROS 2 Bridge & Docker Ready:** Bridges native macOS/Linux cameras into ROS 2 (`sensor_msgs/msg/CompressedImage` + optional `sensor_msgs/msg/CameraInfo`) preserving original host capture timestamps, monitors ROS 2 topics, and merges ROS 2 bag recordings into one unified `.mcap` + `metadata.yaml`.
- **Clock-Sync Health Monitoring:** Real-time 4-timestamp NTP/RTT skew measurement between all hosts and the Docker VM, plus `chronyc tracking` support.
- **Standalone & Offline Video Export:** Works without ROS 2 or Docker; exports synchronized multi-camera grid `.mp4` videos with live decoded ROS 2 message HUD overlays.
- **Web UI + Textual TUI:** Multiplexed WebSocket live multi-camera grid in the browser (click any camera preview for live fullscreen view with `←`/`→` switching) and an SSH-friendly Textual terminal UI.

---

## 1. Installation

Requires Python 3.11–3.13 and [`uv`](https://docs.astral.sh/uv/).

```bash
git clone <your-repo-url> CamBridge
cd CamBridge
uv sync --extra dev
```

On **Linux**, make sure your user has access to `/dev/video*`:
```bash
sudo usermod -aG video "$USER"
# Log out and back in for group changes to take effect
```

On **macOS**, grant Camera permission to your terminal app in **System Settings → Privacy & Security → Camera** when prompted on first capture.

---

## 2. Using Real USB Cameras (macOS & Linux)

### Step A — Discover Persistent Camera IDs
Device indices (`0, 1, 2` on macOS or `/dev/video0, /dev/video2` on Linux) shift across reboots. Always target cameras using their persistent hardware IDs:

```bash
uv run cambridge devices
```

This prints a table with each camera's **Persistent Device ID**, backend, transport type, and supported formats/resolutions:
- **macOS (`avfoundation`):** Uses `AVCaptureDevice.uniqueID` (embeds USB location + model, survives reboots).
- **Linux (`v4l2`):** Uses `/dev/v4l/by-id/...` (USB serial) or `/dev/v4l/by-path/...` (physical USB port—recommended when plugging in 3+ identical cameras that share an empty/identical serial number).

### Step B — Generate a Starter Config Automatically
Each machine generates its own camera config independently (no need to mirror camera lists across PCs):

```bash
# 1. Standalone single machine (auto-discovers real cameras, 1920x1080@30fps, 60s auto-save):
uv run cambridge init-config -o configs/cambridge.yaml

# 2. Primary macOS host with ROS 2 + Docker (mode: distributed, publish_full_stream: true, ros2.enabled: true):
uv run cambridge init-config -o configs/cambridge.yaml --machine-id mac_host --ros2 \
  --ros2-topic /joint_states --ros2-topic /imu/data --ros2-topic /tf

# 3. Secondary Linux machine (`pc2`) connecting to macOS controller (`lablab.local`):
uv run cambridge init-config -o configs/pc2.yaml --machine-id pc2 --mode distributed
```
> **Identical USB cameras on Linux:** If 3+ identical webcams share the same serial in `/dev/v4l/by-id`, inspect `uv run cambridge devices --json` and use each camera's distinct `by_path_path` (`/dev/v4l/by-path/...`) in `configs/pc2.yaml`.

When running **ROS 2 in Docker**, keep your config inside `configs/` (mounted automatically into `/workspace/configs`) and pass `CAMBRIDGE_CONFIG`:
```bash
CAMBRIDGE_CONFIG=/workspace/configs/cambridge.yaml \
  docker compose -f docker/docker-compose.yml -f docker/docker-compose.macos.yml up --build
```

### Step C — Configure Resolution, Format, and Optional Calibration
Edit `cambridge.yaml` (or start from [configs/standalone_macos.yaml](configs/standalone_macos.yaml) / [configs/standalone_linux.yaml](configs/standalone_linux.yaml)):

```yaml
machines:
  - id: mac_host
    host: 127.0.0.1
    storage_dir: ./recordings
    cameras:
      - id: cam_left
        name: Left USB Camera
        backend: avfoundation          # "avfoundation" (macOS), "v4l2" (Linux), "auto", or "mock"
        device_id: "0x14200000046d085e" # Paste Persistent Device ID from `cambridge devices`
        width: 1920                    # Supports up to 4K/8K (e.g. 3840x2160)
        height: 1080
        fps: 30.0
        pixel_format: mjpeg            # "mjpeg" (recommended) or "h264" (VideoToolbox on macOS / V4L2 H264 on Linux)
        jpeg_quality: 90               # Used when encoding uncompressed frames to JPEG
        # Optional: attach ROS/OpenCV calibration YAML to also record & publish CameraInfo
        calibration_file: configs/sample_calibration.yaml
```

> **USB Bandwidth Tips for 3+ Cameras per PC:**
> - Prefer `pixel_format: mjpeg` (1080p@30fps ≈ 5–10 MB/s per camera; 4K@30fps ≈ 15–30 MB/s).
> - Spread cameras across **separate physical USB ports / root hubs** rather than one unpowered USB 2.0 hub.
> - Built-in **Auto-Reconnect Watchdog** (`watchdog.enabled: true`) automatically recovers stalled or momentarily disconnected USB cameras during long runs.

---

## 3. Step-by-Step Usage Guides

### Workflow A — Single-Machine Standalone (No ROS 2 / Docker)

1. **Launch Web UI + live multi-camera preview & recorder:**
   ```bash
   uv run cambridge run --config configs/standalone_mock.yaml --port 8090
   # Or with your real cameras config:
   uv run cambridge run --config cambridge.yaml --port 8090
   ```
   Open `http://127.0.0.1:8090` and press **`R`** (or click **Start Recording**) to start/stop.
   Check **MP4 + JSONL** in the header (or pass `--write-mp4`) if you also want per-camera `.mp4` + `timestamps.jsonl` alongside `.mcap`.
   Select an **Auto-save** interval (`30s`, `1m`, `5m`, `10m`) in the Web UI—or pass `--segment-duration 60` (or set `recording.segment_duration_s: 60` in YAML)—to periodically flush & finalize completed `.mcap` segments (`_seg0000.mcap`, `_seg0001.mcap`, ...) on disk for crash safety. When stopped normally in multi-PC mode, all segments across all machines (including ROS 2 bags) are still merged automatically into one unified `.mcap`.

2. **Or record headlessly from the CLI:**
   ```bash
   uv run cambridge record --config cambridge.yaml --duration 10 --write-mp4
   ```

---

### Workflow B — 2-PC Distributed Mode (3 Cameras on PC 1 + 3 on PC 2)

Works across any mix of **macOS + Linux**, **Linux + Linux**, or **macOS + macOS** over LAN.

1. **On PC 1 (Controller + PC 1's 3 cameras + Web UI):**
   ```bash
   uv run cambridge ctl --config configs/distributed_2pc.yaml --with-local-agent pc1 --host 0.0.0.0 --port 8090
   ```
2. **On PC 2 (Connects over unicast Zenoh TCP `:7447`):**
   Replace `lablab.local` with PC 1's hostname or LAN IP:
   ```bash
   uv run cambridge agent --config configs/distributed_2pc.yaml --machine pc2 --connect tcp/lablab.local:7447
   ```
   *(Add `--full-stream` if you also want PC 2's cameras republished live into ROS 2.)*
3. **Open `http://127.0.0.1:8090`** on PC 1 (or `http://<PC1_IP>:8090` from another machine) to monitor all 6 live feeds (click any camera image for live fullscreen view), check clock skew, and press **`R`** for synchronized recording + automatic MCAP merge.
   *(Tip: for very large multi-hour recordings, set `transport.auto_merge: false` in the controller's YAML config to skip pulling `.mcap` segments over Zenoh on stop, copy them via fast storage/LAN, and merge offline with `cambridge merge`.)*

---

### Workflow C — macOS Host + Linux PC 2 + ROS 2 in Docker (Full Setup)

On macOS, USB cameras run natively on the host while ROS 2 runs inside Docker and connects over unicast Zenoh TCP (`host.docker.internal:7447`).

1. **macOS Terminal 1 — Controller + macOS Cameras + Web UI:**
   ```bash
   uv run cambridge ctl --config configs/macos_ros2_docker.yaml --with-local-agent mac_host --port 8090
   ```
2. **macOS Terminal 2 — ROS 2 Bridge in Docker:**
   ```bash
   # macOS (defaults to ROS 2 Jazzy; set ROS_DISTRO=humble to build Humble instead):
   docker compose -f docker/docker-compose.yml -f docker/docker-compose.macos.yml up --build

   # On Linux (uses host networking):
   docker compose -f docker/docker-compose.yml -f docker/docker-compose.linux.yml up --build

   # Optional: test locally without Docker using the built-in synthetic ROS 2 runtime:
   uv run cambridge ros2-bridge --config configs/macos_ros2_docker.yaml --connect tcp/127.0.0.1:7447 --mock-ros2
   ```
3. **Linux Machine (`pc2`) — Remote Camera Agent (optional for 6-camera split):**
   ```bash
   # Generate pc2's real USB camera config once:
   uv run cambridge init-config -o configs/pc2.yaml --machine-id pc2 --mode distributed

   # Start pc2 agent connected to your macOS controller (`lablab.local:7447`):
   uv run cambridge agent --config configs/pc2.yaml --machine pc2 --connect tcp/lablab.local:7447
   # (Or with mock cameras: --config configs/distributed_2pc.yaml; add --full-stream to also bridge pc2 cams into ROS 2)
   ```
4. **Verify live ROS 2 topics inside the Docker container:**
   ```bash
   # List bridged camera topics & check live Hz:
   docker exec -it cambridge-ros2-bridge bash -c "source /opt/ros/jazzy/setup.bash && ros2 topic list && ros2 topic hz /cam/cam_left/compressed"

   # Publish a test JointState topic (watch it turn green in the Web UI & appear in the recorded MCAP):
   docker exec -it cambridge-ros2-bridge bash -c "source /opt/ros/jazzy/setup.bash && ros2 topic pub -r 10 /joint_states sensor_msgs/msg/JointState '{name: [j1], position: [0.5]}'"
   ```
5. **Record:** Open `http://127.0.0.1:8090` and press **`R`** to start/stop. On stop, all 6 cameras (`mac_host` + `pc2`) and ROS 2 topics (`ros2_bridge`) are automatically merged into:
   ```text
   recordings/<session_id>/<session_id>_merged.mcap
   recordings/<session_id>/metadata.yaml
   ```

#### Connecting to an Existing ROS 2 Docker Stack (Selective Topics)

If your main robot stack runs in its own Docker Compose project (for example, `clp-inspection-robot-ros2` using `rmw_fastrtps_cpp`), CamBridge's `ros2-bridge` container can join that stack's Docker network and listen to/record **only** the specific topics you list:

1. **Find the robot stack's Docker network name** (default Compose networks are `<project>_default`):
   ```bash
   docker network ls
   # Example output: clp-inspection-robot-ros2_default
   ```

2. **Create a Compose override** (e.g., `docker/docker-compose.external-ros2.yml`) that attaches `ros2-bridge` to that external network and matches the robot stack's `ROS_DOMAIN_ID` and `RMW_IMPLEMENTATION`:
   ```yaml
   services:
     ros2-bridge:
       environment:
         ROS_DOMAIN_ID: ${ROS_DOMAIN_ID:-0}
         RMW_IMPLEMENTATION: rmw_fastrtps_cpp
         # Optional: avoids Fast DDS /dev/shm issues across separate containers
         FASTDDS_BUILTIN_TRANSPORTS: UDPv4
       networks:
         - external_ros2

   networks:
     external_ros2:
       external: true
       name: clp-inspection-robot-ros2_default
   ```

3. **List only the topics you want** under `ros2.topics` in your CamBridge YAML config (e.g., `configs/macos_ros2_docker_clp.yaml`):
   ```yaml
   ros2:
     enabled: true
     bridge_id: ros2_bridge
     domain_id: 0
     qos_best_effort: true
     record_bridged_cameras: false
     storage_dir: ./recordings
     topics:
       - /your/topic_1
       - /your/topic_2
   ```
   CamBridge only subscribes to and runs `ros2 bag record -s mcap` on those listed topics; all other robot topics are ignored.

4. **Start CamBridge's ROS 2 bridge with the override:**
   ```bash
   CAMBRIDGE_CONFIG=/workspace/configs/macos_ros2_docker_clp.yaml \
     docker compose \
       -f docker/docker-compose.yml \
       -f docker/docker-compose.macos.yml \
       -f docker/docker-compose.external-ros2.yml \
       up --build
   ```

> **Custom ROS 2 Message Packages (e.g., `custom_interfaces`):**
> - Topics using standard ROS 2 types (`std_msgs`, `sensor_msgs`, `geometry_msgs`, `tf2_msgs`, etc.) work out of the box.
> - If any selected topic uses a custom message package, both live Hz monitoring (`create_subscription(..., raw=True)`) and `ros2 bag record -s mcap` require that package's compiled type-support libraries inside the CamBridge container—either mount/copy the compiled `install/` workspace and `source` its `setup.bash` in `docker/entrypoint.sh`, or build CamBridge's bridge image `FROM` your robot's ROS 2 image.

---

### Workflow D — Terminal TUI Mode (SSH / Headless)

Use the interactive **Textual TUI** alongside (or instead of) the Web UI:

```bash
# Attach to a running `cambridge ctl` or `cambridge run` server (press R to record, Q to quit):
uv run cambridge tui --url http://127.0.0.1:8090

# Or run standalone cameras directly inside the terminal without a browser:
uv run cambridge tui --config configs/standalone_mock.yaml
```

---

## 4. Inspecting, Replaying & Exporting Videos

### Inspect an MCAP Recording (No ROS 2 Required)
```bash
uv run cambridge inspect recordings/<session_id>/<session_id>_merged.mcap
```

### Export Composite Multi-Camera + UTC Timestamp + ROS 2 HUD `.mp4`
Defaults to full **`1920×1080` per camera tile** and **automatically splits into 4K UHD (`3840×2160`) MP4s** when needed (e.g., 6 × 1080p cameras → two synchronized 4K files `_part1.mp4` and `_part2.mp4` with identical start timestamp, frame count, UTC clock, and bottom-left ROS 2 message HUD):

```bash
# Default: 1920x1080 per camera, auto 4K-safe split (6 cams -> 2x 3840x2160 MP4s), auto multi-core parallel:
uv run cambridge export-video recordings/<session_id>/<session_id>_merged.mcap

# Choose grid layout in a single file (--cols 3 -> 3x2, --cols 2 -> 2x3) and encoding quality:
#   --quality standard : default (24 Mbps >=4K / 12 Mbps <4K on macOS VideoToolbox, or libx264 CRF 20)
#   --quality high     : visually lossless (~12 Mbps per 1080p tile, e.g. 72 Mbps for 6x1080p, hardware-accelerated)
#   --quality lossless : bit-exact lossless H.264 (libx264rgb CRF 0, zero compression artifacts; play in VLC/mpv)
uv run cambridge export-video recordings/<session_id>/<session_id>_merged.mcap \
  --split 1 --cols 3 --quality high

# Tune worker count explicitly (defaults to min(8, cpu_count); pass -w 1 for single-process):
uv run cambridge export-video recordings/<session_id>/<session_id>_merged.mcap --workers 8

# Put temporary parallel chunk files on an external SSD (safe on exFAT drives; keeps IPC sockets on local APFS):
uv run cambridge export-video recordings/<session_id>/<session_id>_merged.mcap \
  --split 1 --cols 3 --quality high --temp-dir /Volumes/ExternalSSD/tmp

# Export one individual 1920x1080 MP4 per camera (all synced with the same HUD timestamp):
uv run cambridge export-video recordings/<session_id>/<session_id>_merged.mcap --per-camera

# Or force a single 4K-safe MP4 at 720p tiles (e.g. 3x2 -> 3840x1440, 2x3 -> 2560x2160):
uv run cambridge export-video recordings/<session_id>/<session_id>_merged.mcap \
  --tile-width 1280 --tile-height 720 --split 1 --cols 3 --fps 30
```

### Replay with `ros2 bag play`
Every recorded and merged `.mcap` automatically writes a sibling ROS 2 `metadata.yaml`:

```bash
# Inside the macOS ROS 2 Docker container:
docker exec -it cambridge-ros2-bridge bash -c \
  "source /opt/ros/jazzy/setup.bash && ros2 bag play /workspace/recordings/<session_id>"

# Native Linux ROS 2:
ros2 bag play recordings/<session_id>
# Or pass the file directly:
ros2 bag play recordings/<session_id>/<session_id>_merged.mcap -s mcap
```

### Visual Inspection (Foxglove Studio / Rerun)
Drag any `.mcap` file directly into **Foxglove Studio** or **Rerun** on macOS or Linux—all camera topics (`/cam/*/compressed`), calibrations (`/cam/*/camera_info`), and ROS 2 topics play back synchronized out of the box.

### Manual MCAP Merge (Files or Folders, Parallel or Single-Process)
`cambridge merge` recursively discovers `.mcap` files (including `*_ros2_bag/` subfolders, ignoring macOS `._*.mcap` and hidden folders), sorts every message strictly by nanosecond `log_time`, and supports multi-core parallel time-sliced chunk merging (`-w` / `--workers`) with live merge & write progress bars:

```bash
# Pass a session folder directly to merge all camera + ros2_bag .mcap segments:
uv run cambridge merge recordings/<session_id>/combined.mcap recordings/<session_id>

# Combine multiple host folders with parallel ZSTD compression (optional --temp-dir for external SSD scratch):
uv run cambridge merge combined.mcap pc1_folder/ pc2_folder/ --compression zstd -w 8 --temp-dir /Volumes/ExternalSSD/tmp

# Force single-process streaming merge (zero temporary disk space; ideal for 100+ GB uncompressed external drives):
uv run cambridge merge combined.mcap pc1_folder/ pc2_folder/ -w 1
```

---

## 5. Clock Synchronization Across Machines (Chrony)

CamBridge continuously probes inter-machine clock skew in the UI (Green `< 2 ms`, Yellow `2–10 ms`, Red `> 10 ms`). For sub-millisecond alignment between PC 1 and PC 2 on a LAN:

- **Option 1 (Recommended) — Sync OS clocks with Chrony over wired Ethernet:**
  - On **Linux (PC 1 or PC 2):** `sudo apt install chrony`
  - Configure one machine as local NTP reference (`allow 192.168.0.0/16` and `local stratum 10` in `/etc/chrony/chrony.conf`), and point the other machine (`server <PC1_IP> iburst minpoll 2 maxpoll 4`) to it.
  - Check sync status with `chronyc tracking`.
- **Option 2 — Automatic Merge-Time Skew Compensation:**
  - Set `transport.apply_clock_offset_on_merge: true` in your YAML config so `cambridge ctl` automatically shifts remote machine timestamps by the measured Zenoh RTT clock offset when merging MCAPs.

---

## 6. CLI Command Reference

| Command | Description |
| :--- | :--- |
| `uv run cambridge devices [--include-mock] [--json]` | Discover connected cameras and persistent hardware IDs (`uniqueID` / `by-id` / `by-path`). |
| `uv run cambridge init-config [-o configs/cambridge.yaml] [--ros2] [--mode distributed]` | Auto-generate a starter YAML config (1080p, 60s auto-save) from discovered cameras. |
| `uv run cambridge run -c <cfg.yaml> [-p 8090] [--write-mp4]` | Run single-machine standalone capture + Web UI dashboard. |
| `uv run cambridge record -c <cfg.yaml> [-d 10] [--write-mp4]` | Headless CLI synchronized recording. |
| `uv run cambridge ctl -c <cfg.yaml> [-l pc1] [-p 8090]` | Run multi-PC Zenoh router + controller + Web UI (with optional local agent). |
| `uv run cambridge agent -c <cfg.yaml> -m pc2 --connect tcp/<ip>:7447` | Run headless host camera agent connected to a central controller. |
| `uv run cambridge ros2-bridge -c <cfg.yaml> --connect tcp/<ip>:7447` | Run ROS 2 `CompressedImage` bridge, topic monitor, and MCAP bag recorder. |
| `uv run cambridge tui [--url http://127.0.0.1:8090 \| -c <cfg.yaml>]` | Launch interactive Textual TUI for terminal / SSH monitoring & recording. |
| `uv run cambridge inspect <file.mcap>` | Show MCAP profile, duration, topics, schemas, and message counts. |
| `uv run cambridge merge <out.mcap> <in1> [in2 ...] [--compression none\|lz4\|zstd] [-w N] [--temp-dir <dir>]` | Merge multiple MCAP files/folders into one time-sorted ROS 2 MCAP + `metadata.yaml` (supports parallel chunk stitching). |
| `uv run cambridge export-video <file.mcap> [-o out.mp4] [--cols N] [--split N] [--quality standard\|high\|lossless] [--temp-dir <dir>]` | Render all cameras into a grid `.mp4` with bottom-left ROS 2 message HUD. |

---

## 7. Development & Tests

```bash
uv run pytest -v
uv run ruff check src tests
```

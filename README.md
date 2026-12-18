# CamBridge

Cross-platform (**macOS + Linux**) distributed multi-camera and **ROS 2** synchronized MCAP recording system.

- **Zero-decode native capture:** AVFoundation (`uniqueID` + hardware PTS + VideoToolbox H.264) on macOS; V4L2 (`/dev/v4l/by-id` & `/dev/v4l/by-path` + kernel timestamps) on Linux.
- **Multi-PC sync over LAN:** Split cameras across machines over **Eclipse Zenoh** TCP (`:7447`) with 2-phase `Prepare → Start(barrier) → Stop` and automatic `.mcap` merge.
- **ROS 2 & Docker ready:** Republishes cameras as `sensor_msgs/msg/CompressedImage` (+ optional `CameraInfo`) with original capture timestamps and records ROS 2 topics into the same `.mcap` + `metadata.yaml`.
- **Resilient & inspectable:** Rolling segment auto-save, live disk monitoring with per-machine low-space auto-stop, truncated MCAP recovery (`cambridge clean`), parallel MCAP merging, multi-camera `.mp4` grid export with ROS 2 HUD, Web UI, and Textual TUI.

**Contents:** [Quick Start](#quick-start) · [Network Architecture](#network-architecture) · [Workflows](#workflows) · [Post-Processing](#post-processing) · [Processing & Inference](#processing--inference) · [Configuration & Sync](#configuration--sync) · [CLI Reference](#cli-reference) · [Development](#development)

---

## Quick Start

Requires Python 3.11–3.13 and [`uv`](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/Leung-Kam-Ho/CamBridge.git
cd CamBridge
uv sync --extra dev

# 1. Discover connected cameras and generate a starter config (1080p@30fps, 60s auto-save)
uv run cambridge devices
uv run cambridge init-config -o configs/cambridge.yaml

# 2. Launch the Web UI + live multi-camera preview
uv run cambridge run -c configs/cambridge.yaml --port 8090
```

Open `http://127.0.0.1:8090`, click any feed for fullscreen (`←`/`→` to switch), and press **`R`** to start/stop recording.

> [!NOTE]
> **OS permissions:**
> - **macOS:** Grant Camera permission to your terminal app in **System Settings → Privacy & Security → Camera**.
> - **Linux:** Add your user to the `video` group (`sudo usermod -aG video "$USER"`), then log out and back in.

---

## Network Architecture

How a 2-PC camera setup, the ROS 2 Docker stack, external SSD storage, and native macOS CoreML clients connect over LAN:

![CamBridge System Architecture: Distributed Multi-Camera Capture & ROS 2 Integration](docs/network-architecture.png)

---

## Workflows

### 1. Single Machine (Standalone)

```bash
# Web UI (toggle MP4+JSONL and Auto-save interval in header, or pass --write-mp4 / --segment-duration 60)
uv run cambridge run -c configs/cambridge.yaml --port 8090

# Headless CLI recording (10s)
uv run cambridge record -c configs/cambridge.yaml --duration 10 --write-mp4

# Terminal TUI (standalone or attached to a running `run`/`ctl` server)
uv run cambridge tui -c configs/cambridge.yaml
uv run cambridge tui --url http://127.0.0.1:8090
```

Try without hardware using `-c configs/standalone_mock.yaml`.

### 2. Multi-PC Distributed (macOS + Linux over LAN)

Each machine only needs its own camera entries in its config file.

1. **Controller machine (runs Zenoh router `:7447`, Web UI, and its own local cameras):**
   ```bash
   uv run cambridge ctl -c configs/distributed_2pc.yaml --with-local-agent pc1 --host 0.0.0.0 --port 8090
   ```
2. **Remote camera machine (connects over unicast Zenoh TCP):**
   ```bash
   uv run cambridge init-config -o configs/pc2.yaml --machine-id pc2 --mode distributed

   # Pass --connect explicitly, or omit it when ZENOH_CONNECT is set in .env:
   uv run cambridge agent -c configs/pc2.yaml -m pc2 --connect tcp/<controller-host>:7447
   uv run cambridge agent -c configs/pc2.yaml -m pc2
   ```
   - Add `--full-stream` to also republish this machine's cameras into ROS 2.
   - On macOS, `.local` mDNS hostnames automatically prefer IPv4 over link-local IPv6.
3. **Monitor & record:** Open `http://<controller-host>:8090` and press **`R`**. On stop, all segments merge automatically into `recordings/<session_id>/<session_id>_merged.mcap`.
   - For multi-hour recordings, set `transport.auto_merge: false` in the controller YAML to skip network transfer on stop, copy segments locally, and merge offline with `cambridge merge`.

### 3. ROS 2 Bridge in Docker

On macOS, cameras capture natively on the host while ROS 2 runs in Docker and connects via Zenoh (`tcp/host.docker.internal:7447`).

1. **Generate a ROS 2-enabled config** inside `configs/` (auto-mounted at `/workspace/configs`) and configure `.env`:
   ```bash
   uv run cambridge init-config -o configs/cambridge.yaml --machine-id mac_host --ros2 \
     --ros2-topic /joint_states --ros2-topic /imu/data --ros2-topic /tf

   cp .env.example .env
   # Set CAMBRIDGE_STORAGE_DIR, CAMBRIDGE_CONFIG, and ZENOH_CONNECT in .env
   ```
2. **Start the host controller:**
   ```bash
   uv run cambridge ctl -c configs/cambridge.yaml --with-local-agent mac_host --port 8090
   ```
3. **Start the ROS 2 bridge container** (defaults to ROS 2 Jazzy; set `ROS_DISTRO=humble` for Humble):
   ```bash
   # macOS (reads CAMBRIDGE_STORAGE_DIR, CAMBRIDGE_CONFIG, ZENOH_CONNECT from .env)
   docker compose --env-file .env \
     -f docker/docker-compose.yml -f docker/docker-compose.macos.yml up --build

   # Linux (host networking)
   docker compose --env-file .env \
     -f docker/docker-compose.yml -f docker/docker-compose.linux.yml up --build

   # Optional: test without Docker using the built-in mock ROS 2 runtime
   uv run cambridge ros2-bridge -c configs/macos_ros2_docker.yaml --connect tcp/127.0.0.1:7447 --mock-ros2
   ```

4. **Verify bridged topics:**
   ```bash
   docker exec -it cambridge-ros2-bridge bash -c \
     "source /opt/ros/jazzy/setup.bash && ros2 topic list && ros2 topic hz /cam/cam_left/compressed"
   ```

> [!CAUTION]
> **Docker storage mount:** [docker/docker-compose.yml](docker/docker-compose.yml) bind-mounts `${CAMBRIDGE_STORAGE_DIR:-../recordings}` to `/workspace/recordings` and sets `CAMBRIDGE_ROS2_STORAGE_DIR=/workspace/recordings` inside the container so ROS 2 bags always land on the host.
> - To record to an external SSD, set `CAMBRIDGE_STORAGE_DIR=/Volumes/ExternalSSD/recording` in `.env`, pass `--env-file .env` to `docker compose`, and allow `/Volumes` in **Docker Desktop → Settings → Resources → File Sharing**.
> - If an older container previously recorded to an unmounted path, copy it out with `docker cp cambridge-ros2-bridge:<storage_dir> <host_dest>` **before** rebuilding or running `docker compose down`.

<details>
<summary><strong>Advanced: Connecting to an Existing ROS 2 Docker Stack & Custom Message Packages</strong></summary>

To record specific topics from an existing robot Docker Compose stack (e.g., `clp-inspection-robot-ros2` using `rmw_fastrtps_cpp`):

1. Find the robot stack's network via `docker network ls` (typically `<project>_default`).
2. Create a Compose override (see [docker/docker-compose.clp.yml](docker/docker-compose.clp.yml)) matching `ROS_DOMAIN_ID` and `RMW_IMPLEMENTATION`:
   ```yaml
   services:
     ros2-bridge:
       environment:
         ROS_DOMAIN_ID: ${ROS_DOMAIN_ID:-0}
         RMW_IMPLEMENTATION: rmw_fastrtps_cpp
         FASTDDS_BUILTIN_TRANSPORTS: UDPv4  # avoids Fast DDS /dev/shm issues across containers
       networks:
         - external_ros2

   networks:
     external_ros2:
       external: true
       name: clp-inspection-robot-ros2_default
   ```
3. List only the topics you want under `ros2.topics` in your YAML config (see [configs/macos_ros2_docker_clp.yaml](configs/macos_ros2_docker_clp.yaml)) and launch with all three Compose files:
   ```bash
   docker compose --env-file .env \
     -f docker/docker-compose.yml -f docker/docker-compose.macos.yml \
     -f docker/docker-compose.clp.yml up --build
   ```
4. **Custom ROS 2 message types:** Standard ROS 2 types (`std_msgs`, `sensor_msgs`, `geometry_msgs`, `tf2_msgs`) work out of the box. For custom interfaces, mount/copy the compiled `install/` workspace and `source` its `setup.bash` in `docker/entrypoint.sh`, or build the bridge image `FROM` your robot's ROS 2 image.

</details>

<details>
<summary><strong>Advanced: Installing CamBridge into Another <code>uv</code> + Robot Docker Project</strong></summary>

Instead of running CamBridge from a separate repo with an `external` Docker network, you can install it directly into your robot project (Python 3.11–3.13):

```bash
# From GitHub (works on any machine):
uv add git+https://github.com/Leung-Kam-Ho/CamBridge.git

# Pull newer commits from main later (`uv sync` alone stays pinned to uv.lock):
uv sync --upgrade-package cambridge

# Or local editable install on the same machine (picks up edits immediately):
uv add --editable /path/to/CamBridge
```

Then add `cambridge-ros2-bridge` directly to your robot's own `docker-compose.yml` (it automatically shares your robot stack's network, `ROS_DOMAIN_ID`, and `RMW_IMPLEMENTATION`—no `docker-compose.clp.yml` override needed):

```yaml
services:
  cambridge-ros2-bridge:
    image: cambridge-ros2:jazzy  # or build FROM your robot image to include custom_interfaces
    extra_hosts:
      - "host.docker.internal:host-gateway"
    environment:
      ROS_DOMAIN_ID: ${ROS_DOMAIN_ID:-0}
      RMW_IMPLEMENTATION: rmw_fastrtps_cpp
      FASTDDS_BUILTIN_TRANSPORTS: UDPv4
      CAMBRIDGE_CONFIG: /workspace/configs/cambridge.yaml
      ZENOH_CONNECT: ${ZENOH_CONNECT:-tcp/host.docker.internal:7447}
      CAMBRIDGE_ROS2_STORAGE_DIR: /workspace/recordings
    volumes:
      - ./configs:/workspace/configs:ro
      - ${CAMBRIDGE_STORAGE_DIR:-./recordings}:/workspace/recordings
    restart: unless-stopped
```

Building the bridge service `FROM` your robot's ROS 2 image (installing CamBridge with `uv pip install git+https://github.com/Leung-Kam-Ho/CamBridge.git`) automatically exposes your custom ROS 2 message interfaces for live Hz monitoring too.

</details>

---

## Post-Processing

### Clean & Recover Truncated MCAPs

If storage ran out or a capture crashed mid-segment, salvage intact messages from truncated `.mcap` files and remove 0-byte/unrecoverable segments before merging:

```bash
# Preview what would be salvaged or deleted (read-only)
uv run cambridge clean recordings/ --dry-run

# Repair truncated segments in-place (CRC-validated) and delete 0-byte / unrecoverable files
uv run cambridge clean recordings/
```

Pass `--no-delete` to keep unrecoverable files on disk, or `--no-recover` to skip repair.

### Merge MCAPs

Recursively discovers `.mcap` files (including `*_ros2_bag/` subfolders, ignoring macOS `._*` metadata), sorts strictly by nanosecond `log_time`, and writes a sibling ROS 2 `metadata.yaml`:

```bash
# Merge a folder (auto multi-core parallel; use --temp-dir on external SSDs for large merges)
uv run cambridge merge recordings/merged.mcap recordings/<session_id> --temp-dir recordings/_tmp

# Merge multiple folders with ZSTD compression, skipping any broken segments without modifying them
uv run cambridge merge merged.mcap host1_dir/ host2_dir/ --compression zstd -w 8 --skip-corrupted

# Single-process streaming merge (zero temporary disk space)
uv run cambridge merge merged.mcap host1_dir/ host2_dir/ -w 1
```

### Export Multi-Camera Grid `.mp4`

Defaults to full `1920×1080` per camera tile, auto-splitting into 4K UHD (`3840×2160`) parts (e.g., 6 × 1080p → two synced 4K files) with UTC clock and bottom-left ROS 2 message HUD:

```bash
# Default 4K-safe auto-split grid (multi-core)
uv run cambridge export-video recordings/<session_id>/<session_id>_merged.mcap

# Single 3x2 grid at high quality with external SSD temp scratch
uv run cambridge export-video recordings/<session_id>/<session_id>_merged.mcap \
  --split 1 --cols 3 --quality high --temp-dir /Volumes/ExternalSSD/tmp

# One individual synced 1080p MP4 per camera
uv run cambridge export-video recordings/<session_id>/<session_id>_merged.mcap --per-camera
```

| Option | Values / Notes |
| :--- | :--- |
| `--quality` | `standard` (default), `high` (~12 Mbps/tile, HW-accelerated), `lossless` (`libx264rgb` CRF 0) |
| `--split` / `--cols` | Force output part count and grid columns (e.g. `--split 1 --cols 3`) |
| `--tile-width` / `--tile-height` | Resize tiles (e.g. `1280×720` for a single 4K-safe 3×2 grid) |
| `-w` / `--workers` | Worker count (default `min(8, cpu_count)`; `-w 1` for single-process) |
| `--temp-dir` | Scratch directory for parallel chunks (safe on exFAT external drives) |

### Inspect & Replay

```bash
# Quick summary (no ROS 2 required)
uv run cambridge inspect recordings/<session_id>/<session_id>_merged.mcap

# Replay with ROS 2 (native Linux, or inside Docker via `docker exec -it cambridge-ros2-bridge ...`)
ros2 bag play recordings/<session_id>
```

You can also drag any `.mcap` directly into **Foxglove Studio** or **Rerun** for synchronized playback.

---

## Processing & Inference

Keep `pixel_format: mjpeg` for live CV/ML processing—each frame is an independent JPEG that decodes cleanly with OpenCV, Pillow, `cv_bridge`, or `coremltools` (unlike `h264`, which requires a stateful decoder).

| Option | Where It Runs | Best For |
| :--- | :--- | :--- |
| **ROS 2 `CompressedImage`** | Linux / Docker ROS 2 node | Standard ROS 2 CV pipelines (`cv2.imdecode` / `image_transport`) |
| **Native Zenoh (`ZenohBus`)** | macOS (Apple Silicon ANE/GPU) | Lowest-latency live CoreML inference across all cameras without Docker |
| **HTTP Snapshot API** | macOS / any LAN host | Quick prototyping or low-FPS polling (`/api/cameras/<id>/snapshot.jpg`) |
| **Offline MCAP Reader** | macOS / Linux (no ROS 2 needed) | Batch CoreML / Python inference on recorded `.mcap` files |

<details>
<summary><strong>1. ROS 2 Node (<code>sensor_msgs/msg/CompressedImage</code> + OpenCV / <code>image_transport</code>)</strong></summary>

CamBridge publishes camera topics with **BEST_EFFORT** QoS by default (`ros2.qos_best_effort: true`). Subscribe with `qos_profile_sensor_data` (or set `ros2.qos_best_effort: false` in YAML to publish as `RELIABLE`, which matches both `RELIABLE` and `BEST_EFFORT` subscribers):

```python
import cv2
import numpy as np
from rclpy.qos import qos_profile_sensor_data
from sensor_msgs.msg import CompressedImage

self.create_subscription(
    CompressedImage,
    "/cam/mac_host_cam_0/compressed",
    self.on_image,
    qos_profile_sensor_data,
)

def on_image(self, msg: CompressedImage) -> None:
    bgr = cv2.imdecode(np.frombuffer(msg.data, dtype=np.uint8), cv2.IMREAD_COLOR)
    # Process `bgr` (original capture timestamp is in `msg.header.stamp`)
```

If a downstream ROS 2 node (such as RViz2's `Image` display in Jazzy) requires raw `sensor_msgs/msg/Image`, decompress on the fly with `image_transport`:

```bash
ros2 run image_transport republish --ros-args \
  -p in_transport:=compressed \
  -p out_transport:=raw \
  -r in/compressed:=/cam/mac_host_cam_0/compressed \
  -r out:=/cam/mac_host_cam_0 \
  -p qos_overrides./cam/mac_host_cam_0/compressed.subscription.reliability:=best_effort
```

</details>

<details>
<summary><strong>2. macOS CoreML — Live via Zenoh (Lowest Latency, All Cameras)</strong></summary>

Run natively on macOS (outside Docker) for full Apple Neural Engine / Metal GPU acceleration (`compute_units=ct.ComputeUnit.ALL`). Requires `transport.publish_full_stream: true`:

```python
import io
import threading
import coremltools as ct
from PIL import Image

from cambridge.protocol import decode_frame_packet
from cambridge.transport import ZenohBus

model = ct.models.MLModel("your_model.mlpackage", compute_units=ct.ComputeUnit.ALL)

latest = {}
ready = threading.Event()

def on_frame(_key: str, payload: bytes) -> None:
    frame = decode_frame_packet(payload)
    latest[frame.camera_id] = frame  # drop older frames so inference stays real-time
    ready.set()

bus = ZenohBus(mode="client", connect=["tcp/<controller-host>:7447"])
bus.open()
# Subscribe to one camera, or bus.topics.all_camera_frames() for all cameras
bus.subscribe(bus.topics.camera_frame("mac_host", "mac_host_cam_0"), on_frame)

try:
    while True:
        ready.wait()
        ready.clear()
        for cam_id, frame in list(latest.items()):
            img = Image.open(io.BytesIO(frame.data)).convert("RGB")
            out = model.predict({"image": img.resize((640, 640))})
            print(cam_id, frame.wall_ns, out)
finally:
    bus.close()
```

</details>

<details>
<summary><strong>3. macOS CoreML — Live via Web UI HTTP Snapshot</strong></summary>

```python
import io
import urllib.request
import coremltools as ct
from PIL import Image

model = ct.models.MLModel("your_model.mlpackage", compute_units=ct.ComputeUnit.ALL)
raw = urllib.request.urlopen(
    "http://<controller-host>:8090/api/cameras/mac_host_cam_0/snapshot.jpg"
).read()
img = Image.open(io.BytesIO(raw)).convert("RGB")
out = model.predict({"image": img.resize((640, 640))})
```

</details>

<details>
<summary><strong>4. macOS CoreML — Offline Batch Inference on Recorded <code>.mcap</code></strong></summary>

Read recorded camera frames directly in Python on macOS without ROS 2 or Docker:

```python
import io
import coremltools as ct
from mcap.reader import make_reader
from PIL import Image

from cambridge.recorder import decode_compressed_image_cdr

model = ct.models.MLModel("your_model.mlpackage", compute_units=ct.ComputeUnit.ALL)

with open("recordings/<session_id>/<session_id>_merged.mcap", "rb") as f:
    for _schema, _ch, msg in make_reader(f).iter_messages(
        topics=["/cam/mac_host_cam_0/compressed"]
    ):
        decoded = decode_compressed_image_cdr(msg.data)
        img = Image.open(io.BytesIO(decoded.data)).convert("RGB")
        out = model.predict({"image": img.resize((640, 640))})
```

</details>

---

## Configuration & Sync

Starter templates live in [configs/standalone_macos.yaml](configs/standalone_macos.yaml), [configs/standalone_linux.yaml](configs/standalone_linux.yaml), and [configs/sample_calibration.yaml](configs/sample_calibration.yaml).

```yaml
machines:
  - id: mac_host
    host: 127.0.0.1
    storage_dir: ./recordings
    cameras:
      - id: cam_left
        name: Left USB Camera
        backend: avfoundation           # avfoundation | v4l2 | auto | mock
        device_id: "0x14200000046d085e" # Persistent ID from `cambridge devices`
        width: 1920                     # Supports up to 4K/8K
        height: 1080
        fps: 30.0
        pixel_format: mjpeg             # mjpeg (recommended) | h264
        jpeg_quality: 90
        calibration_file: configs/sample_calibration.yaml  # optional CameraInfo
```

### `.env` Overrides (Storage & Zenoh)

Copy [.env.example](.env.example) to `.env` to control recording storage and Zenoh endpoints in one place without editing YAML configs per machine or drive. Precedence: **CLI flags > shell env > `.env` > YAML**.

```dotenv
CAMBRIDGE_STORAGE_DIR=/Volumes/ExternalSSD/recording
ZENOH_CONNECT=tcp/<controller-host>:7447
CAMBRIDGE_CONFIG=/workspace/configs/cambridge.yaml
```

| Variable | Used By | Effect |
| :--- | :--- | :--- |
| `CAMBRIDGE_STORAGE_DIR` | Host + Docker | Overrides `recording.output_dir`, `machines[*].storage_dir`, `ros2.storage_dir`, and bind-mounts into `/workspace/recordings` in Docker. |
| `ZENOH_CONNECT` | Host + Docker | Sets `transport.connect` (comma-separated for multiple endpoints), letting you omit `--connect` on `agent` and `ros2-bridge`. |
| `CAMBRIDGE_ROS2_STORAGE_DIR` | Docker (auto-set) | Overrides `ros2.storage_dir` independently (defaults to `/workspace/recordings` inside Docker). |
| `CAMBRIDGE_CONFIG` / `ROS_DOMAIN_ID` | Docker Compose | Config path inside `/workspace/configs` and ROS 2 domain ID when passing `--env-file .env`. |

### YAML & Hardware Tips

- **Persistent IDs:** Always use `AVCaptureDevice.uniqueID` on macOS or `/dev/v4l/by-id/...` on Linux. For 3+ identical Linux webcams sharing a serial, use `by_path_path` (`/dev/v4l/by-path/...`) from `uv run cambridge devices --json`.
- **USB bandwidth:** Prefer `mjpeg` (~5–10 MB/s per 1080p@30fps camera), spread cameras across separate physical USB root hubs, and leave `watchdog.enabled: true` for automatic disconnect/stall recovery.
- **Crash-safe rolling segments:** Set `recording.segment_duration_s: 60` (or `--segment-duration 60`) to periodically finalize `_seg0000.mcap`, `_seg0001.mcap`, etc.
- **Storage monitor & per-machine auto-stop:** The Web UI and TUI show live per-machine free disk space, usage %, and remaining-time ETA (yellow at `recording.warn_free_gb: 20`, red at `recording.min_free_gb: 2`). If a drive hits `min_free_gb` during recording, **only that machine** cleanly finalizes its active segment and stops—other machines keep recording uninterrupted (set `min_free_gb: 0` to disable).

<details>
<summary><strong>Clock Synchronization Across Machines (Chrony)</strong></summary>

CamBridge continuously probes inter-machine clock skew in the UI (Green `< 2 ms`, Yellow `2–10 ms`, Red `> 10 ms`).

- **OS clock sync (recommended):** Install `chrony` (`sudo apt install chrony` on Linux), configure one host as local NTP reference (`allow 192.168.0.0/16` and `local stratum 10` in `/etc/chrony/chrony.conf`), point the other host to it (`server <PC1_IP> iburst minpoll 2 maxpoll 4`), and verify with `chronyc tracking`.
- **Merge-time skew compensation:** Set `transport.apply_clock_offset_on_merge: true` to shift remote timestamps by the measured Zenoh RTT offset during merge.

</details>

---

## CLI Reference

| Command | Description |
| :--- | :--- |
| `cambridge devices [--include-mock] [--json]` | Discover cameras and persistent hardware IDs. |
| `cambridge init-config [-o <path>] [--ros2] [--mode distributed]` | Generate a starter YAML config from connected cameras. |
| `cambridge run -c <cfg> [-p 8090] [--write-mp4] [-s 60]` | Single-machine capture + Web UI dashboard. |
| `cambridge record -c <cfg> [-d 10] [--write-mp4]` | Headless CLI synchronized recording. |
| `cambridge ctl -c <cfg> [-l <machine>] [-p 8090]` | Multi-PC Zenoh router + controller + Web UI. |
| `cambridge agent -c <cfg> -m <machine> [--connect tcp/<host>:7447]` | Headless remote camera agent (`--connect` optional if `ZENOH_CONNECT` is in `.env`; `--full-stream` for live ROS 2). |
| `cambridge ros2-bridge -c <cfg> [--connect tcp/<host>:7447]` | ROS 2 `CompressedImage` bridge, topic monitor, and bag recorder (`--connect` optional if `ZENOH_CONNECT` is in `.env`). |
| `cambridge tui [--url <url> \| -c <cfg>]` | Terminal TUI for SSH / headless monitoring & recording. |
| `cambridge inspect <file.mcap>` | Show profile, duration, topics, schemas, and message counts. |
| `cambridge clean <path...> [--dry-run] [--no-recover] [--no-delete]` | Recover truncated MCAPs in-place and delete empty/broken files. |
| `cambridge merge <out.mcap> <in...> [--compression ...] [-w N] [--temp-dir <dir>] [--skip-corrupted]` | Merge MCAP files/folders into one time-sorted MCAP + `metadata.yaml`. |
| `cambridge export-video <file.mcap> [-o out.mp4] [--cols N] [--split N] [--quality ...]` | Export synced multi-camera grid `.mp4` with ROS 2 HUD. |

*(Prefix commands with `uv run` when running from the project workspace.)*

---

## Development

```bash
uv run pytest -v
uv run ruff check src tests
```

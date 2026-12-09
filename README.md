# CamBridge

Cross-platform (macOS + Linux) distributed multi-camera and ROS 2 synchronized MCAP recording system.

## Quick Start

```bash
# Install dependencies with uv
uv sync --extra dev

# Discover connected cameras with persistent hardware IDs
uv run cambridge devices
```

### 1. Single-Machine Standalone Mode (No ROS 2 / Docker Required)

```bash
# Live multi-camera Web UI + synchronized MCAP/MP4 recording (press R to start/stop)
uv run cambridge run --config configs/standalone_mock.yaml --port 8090

# Headless CLI recording
uv run cambridge record --config configs/standalone_mock.yaml --duration 5
```

### 2. Multi-PC Distributed Mode (Zenoh + Clock Monitor + Auto MCAP Merge)

```bash
# PC 1 (embedded Zenoh router + Web UI + PC 1's 3 cameras):
uv run cambridge ctl --config configs/distributed_2pc.yaml --with-local-agent pc1 --port 8090

# PC 2 (connects over unicast TCP to PC 1, streams previews + records locally):
uv run cambridge agent --config configs/distributed_2pc.yaml --machine pc2 --connect tcp/127.0.0.1:7447
```

### 3. macOS Host + ROS 2 in Docker (or Native Linux ROS 2)

```bash
# Terminal 1 (on macOS host — native camera capture + Zenoh router + Web UI):
uv run cambridge ctl --config configs/macos_ros2_docker.yaml --with-local-agent mac_host --port 8090

# Terminal 2 (ROS 2 Jazzy in Docker on macOS — bridges cameras into ROS 2 & records ROS 2 topics):
docker compose -f docker/docker-compose.yml -f docker/docker-compose.macos.yml up --build

# Or on Linux (host networking):
docker compose -f docker/docker-compose.yml -f docker/docker-compose.linux.yml up --build

# Or test locally without Docker using the synthetic ROS 2 runtime:
uv run cambridge ros2-bridge --config configs/macos_ros2_docker.yaml --connect tcp/127.0.0.1:7447 --mock-ros2
```

### 4. Terminal TUI Mode (SSH / Headless)

```bash
# Attach to any running CamBridge Web UI / controller (press R to start/stop, Q to quit):
uv run cambridge tui --url http://127.0.0.1:8090

# Or run standalone cameras directly inside the TUI:
uv run cambridge tui --config configs/standalone_mock.yaml
```

Every recorded and merged `.mcap` automatically writes a sibling ROS 2 `metadata.yaml`, so you can replay sessions directly with `ros2 bag play <session_dir>` or `ros2 bag play <file>.mcap`, or inspect them natively in Foxglove Studio. Add `calibration_file: configs/sample_calibration.yaml` to any camera to also record and publish synchronized `sensor_msgs/msg/CameraInfo`.

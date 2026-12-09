# CamBridge

Cross-platform (macOS + Linux) distributed multi-camera and ROS 2 synchronized MCAP recording system.

## Quick Start

```bash
# Install dependencies with uv
uv sync --extra dev

# Discover connected cameras with persistent hardware IDs
uv run cambridge devices
```

### Phase 1 — Single-Machine Standalone Mode

```bash
# Live multi-camera Web UI + synchronized MCAP/MP4 recording (press R to start/stop)
uv run cambridge run --config configs/standalone_mock.yaml

# Headless CLI recording
uv run cambridge record --config configs/standalone_mock.yaml --duration 5
```

### Phase 2 — 2-PC Distributed Mode (Zenoh + Clock Monitor + Auto MCAP Merge)

```bash
# On PC 1 (embedded Zenoh router + Web UI + PC 1's 3 cameras):
uv run cambridge ctl --config configs/distributed_2pc.yaml --with-local-agent pc1

# On PC 2 (connects over unicast TCP to PC 1, streams previews + records PC 2's 3 cameras locally):
uv run cambridge agent --config configs/distributed_2pc.yaml --machine pc2 --connect tcp/127.0.0.1:7447
```

When you stop recording from the Web UI (or API), the controller automatically pulls remote `.mcap` files over Zenoh and merges all 6 camera topics into one timestamp-aligned ROS 2 `.mcap`.

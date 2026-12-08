# CamBridge

Cross-platform (macOS + Linux) multi-camera and ROS 2 synchronized recording system.

## Quick Start (Phase 1 — Standalone Multi-Camera)

```bash
# Install dependencies with uv
uv sync --extra dev

# Discover connected cameras with persistent hardware IDs
uv run cambridge devices

# Run standalone Web UI + multi-camera recorder (with mock cameras or your YAML config)
uv run cambridge run --config configs/standalone_mock.yaml

# Run headless recording for 5 seconds
uv run cambridge record --config configs/standalone_mock.yaml --duration 5
```

"""Controllers for local standalone capture and multi-host orchestration."""

from cambridge.controller.local_agent import CameraRunner, LocalAgent
from cambridge.controller.orchestrator import MultiHostOrchestrator
from cambridge.controller.remote_agent import DistributedAgent

__all__ = ["CameraRunner", "DistributedAgent", "LocalAgent", "MultiHostOrchestrator"]

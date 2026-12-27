"""Attention Coordinator Collector package."""
from src.config import CollectorConfig, RunConfig
from src.checkpoints import CheckpointStore
from src.intervals import compute_windows, bootstrap_checkpoints, THRESHOLDS, WINDOW_ORDER
from src.gmail_adapter import GmailAdapter
from src.sessions_adapter import SessionsAdapter
from src.schema import CollectorOutput, Event, WindowInfo, SourceStatus, validate_output, JSON_SCHEMA
from src.artifacts import ArtifactManager

__all__ = [
    "CollectorConfig",
    "RunConfig",
    "CheckpointStore",
    "compute_windows",
    "bootstrap_checkpoints",
    "THRESHOLDS",
    "WINDOW_ORDER",
    "GmailAdapter",
    "SessionsAdapter",
    "CollectorOutput",
    "Event",
    "WindowInfo",
    "SourceStatus",
    "validate_output",
    "JSON_SCHEMA",
    "ArtifactManager",
]
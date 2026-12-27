"""Interval and checkpoint logic."""
from dataclasses import dataclass
from enum import Enum

# Thresholds in seconds
THRESHOLDS = {
    "hour": 3600,      # 1 hour
    "day": 86400,      # 24 hours
    "week": 604800,    # 168 hours
}

WINDOW_ORDER = ["hour", "day", "week"]


class WindowStatus(str, Enum):
    NOT_DUE = "not_due"
    READY = "ready"
    PARTIAL = "partial"
    FAILED = "failed"


@dataclass
class WindowSpec:
    window: str
    status: WindowStatus
    from_ts: int | None
    to_ts: int | None
    event_ids: list[str]

    def to_dict(self) -> dict:
        return {
            "status": self.status.value,
            "from": self._fmt(self.from_ts),
            "to": self._fmt(self.to_ts),
            "event_ids": self.event_ids,
        }

    @staticmethod
    def _fmt(ts: int | None) -> str | None:
        if ts is None:
            return None
        from datetime import datetime, timezone
        return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def compute_windows(
    cutoff_at: int,
    checkpoints: dict[str, int],
    bootstrap_policy: str = "lookback",
) -> dict[str, WindowSpec]:
    """
    Compute window specs for hour/day/week based on checkpoints and cutoff.

    Args:
        cutoff_at: Upper bound for all windows (collection start time)
        checkpoints: Dict of window -> last processed timestamp
        bootstrap_policy: "lookback" (default) or "from_now"

    Returns:
        Dict of window -> WindowSpec
    """
    result = {}

    for window in WINDOW_ORDER:
        threshold = THRESHOLDS[window]
        checkpoint = checkpoints.get(window)

        if checkpoint is None:
            # First run - apply bootstrap policy
            if bootstrap_policy == "lookback":
                checkpoint = cutoff_at - threshold
            else:  # from_now
                checkpoint = cutoff_at

        if cutoff_at - checkpoint >= threshold:
            # Window is due
            result[window] = WindowSpec(
                window=window,
                status=WindowStatus.READY,
                from_ts=checkpoint,
                to_ts=cutoff_at,
                event_ids=[],  # Filled by collector
            )
        else:
            # Not due yet
            result[window] = WindowSpec(
                window=window,
                status=WindowStatus.NOT_DUE,
                from_ts=checkpoint,
                to_ts=None,
                event_ids=[],
            )

    return result


def bootstrap_checkpoints(cutoff_at: int, policy: str = "lookback") -> dict[str, int]:
    """Generate initial checkpoints for first run."""
    if policy == "from_now":
        return {w: cutoff_at for w in WINDOW_ORDER}
    return {w: cutoff_at - THRESHOLDS[w] for w in WINDOW_ORDER}
"""Fail-closed activation gate for attention-coordinator collection."""
from __future__ import annotations

from collections.abc import Mapping

REQUIRED_WINDOWS = ("hour", "day", "week")


def check_collection_gate(
    *,
    activation_requested: bool,
    max_catchup_seconds: int | None,
    cutoff_at: int,
    checkpoints: Mapping[str, int],
) -> tuple[bool, str]:
    """Allow collection only after explicit activation and an approved gap limit."""
    if not activation_requested:
        return False, "explicit collection activation is missing"
    if (
        not isinstance(max_catchup_seconds, int)
        or isinstance(max_catchup_seconds, bool)
        or max_catchup_seconds <= 0
    ):
        return False, "no approved catch-up boundary is configured"
    missing = sorted(set(REQUIRED_WINDOWS) - set(checkpoints))
    if missing:
        return False, f"checkpoint windows missing: {', '.join(missing)}"
    for window in REQUIRED_WINDOWS:
        checkpoint = checkpoints[window]
        if not isinstance(checkpoint, int) or isinstance(checkpoint, bool) or checkpoint <= 0:
            return False, f"checkpoint for {window} is absent or invalid"
        gap = cutoff_at - checkpoint
        if gap < 0:
            return False, f"checkpoint for {window} is newer than the trigger cutoff"
        if gap > max_catchup_seconds:
            return False, f"stale window {window}: gap {gap}s exceeds approved {max_catchup_seconds}s"
    return True, "activation and catch-up boundary checks passed"


def check_saved_profile_gate(
    *,
    activation_requested: bool,
    saved_activation: str,
    saved_max_catchup_seconds: int | None,
    cli_max_catchup_seconds: int | None,
    cutoff_at: int,
    checkpoints: Mapping[str, int],
) -> tuple[bool, str]:
    """Require the caller's value to match the saved profile config exactly."""
    if saved_activation != "enabled":
        return False, "profile config collection_activation is hold"
    if cli_max_catchup_seconds != saved_max_catchup_seconds:
        return False, "CLI catch-up boundary does not match saved profile config"
    return check_collection_gate(
        activation_requested=activation_requested,
        max_catchup_seconds=saved_max_catchup_seconds,
        cutoff_at=cutoff_at,
        checkpoints=checkpoints,
    )

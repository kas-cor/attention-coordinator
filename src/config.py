"""Configuration for the collector."""
from pathlib import Path
import re
from typing import Any
from pydantic import BaseModel, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

PLUGIN_DIR = Path(__file__).resolve().parents[1]
EXPECTED_STATE_DB = PLUGIN_DIR / "state.db"
EXPECTED_ARTIFACTS_DIR = PLUGIN_DIR / "artifacts"
EXPECTED_PROFILES_ROOT = PLUGIN_DIR.parents[2]
PROFILE_CONFIG_PATH = PLUGIN_DIR / "config.yaml"


def load_profile_runtime_config() -> dict[str, Any]:
    """Read the few simple top-level runtime scalars from this profile's YAML.

    This deliberately fails closed on missing, duplicate, or changed path values.
    It does not search other profiles or use a fallback configuration.
    """
    if not PROFILE_CONFIG_PATH.is_file():
        raise ValueError(f"Profile configuration is missing: {PROFILE_CONFIG_PATH}")
    text = PROFILE_CONFIG_PATH.read_text(encoding="utf-8")
    keys = ("state_db", "artifacts_dir", "collector_script", "max_catchup_seconds", "collection_activation")
    values: dict[str, str | None] = {}
    for key in keys:
        matches = []
        for line in text.splitlines():
            if not line or line[0].isspace() or line.lstrip().startswith("#"):
                continue
            match = re.match(rf"^{re.escape(key)}\s*:\s*(.*?)\s*$", line)
            if match:
                raw = match.group(1).split(" #", 1)[0].strip()
                if raw.startswith(("'", '"')) and raw.endswith(raw[0]):
                    raw = raw[1:-1]
                matches.append(raw or None)
        if len(matches) > 1:
            raise ValueError(f"Duplicate top-level setting {key} in {PROFILE_CONFIG_PATH}")
        values[key] = matches[0] if matches else None

    expected_paths = {
        "state_db": EXPECTED_STATE_DB,
        "artifacts_dir": EXPECTED_ARTIFACTS_DIR,
        "collector_script": PLUGIN_DIR / "collect.py",
    }
    for key, expected in expected_paths.items():
        raw = values[key]
        if raw is None or Path(raw).resolve() != expected.resolve():
            raise ValueError(f"{key} must equal the exact profile path {expected}")

    raw_limit = values["max_catchup_seconds"]
    try:
        max_catchup_seconds = int(raw_limit) if raw_limit is not None else None
    except ValueError as exc:
        raise ValueError("max_catchup_seconds must be a positive integer") from exc
    if max_catchup_seconds is not None and max_catchup_seconds <= 0:
        raise ValueError("max_catchup_seconds must be a positive integer")

    activation = values["collection_activation"] or "hold"
    if activation not in {"hold", "enabled"}:
        raise ValueError("collection_activation must be 'hold' or 'enabled'")
    return {
        **{key: Path(values[key]) for key in expected_paths},
        "max_catchup_seconds": max_catchup_seconds,
        "collection_activation": activation,
    }


class CollectorConfig(BaseSettings):
    """Runtime settings; state and artifact paths are profile-locked."""

    model_config = SettingsConfigDict(
        env_prefix="ATTN_COLLECTOR_",
        case_sensitive=False,
        extra="ignore",
    )

    # No database or artifact fallback: the caller must bind the exact profile paths.
    profiles_root: Path = Field(
        default=EXPECTED_PROFILES_ROOT,
        description="Root directory containing Hermes profiles",
    )
    state_db: Path = Field(
        ...,
        description="Plugin state database (checkpoints, runs, findings)",
    )
    artifacts_dir: Path = Field(
        ...,
        description="Directory for large payload artifacts",
    )

    @field_validator("profiles_root")
    @classmethod
    def _validate_profiles_root(cls, value: Path) -> Path:
        if value.resolve() != EXPECTED_PROFILES_ROOT.resolve():
            raise ValueError(f"profiles_root must be {EXPECTED_PROFILES_ROOT}")
        return value

    @field_validator("state_db")
    @classmethod
    def _validate_state_db(cls, value: Path) -> Path:
        if value.resolve() != EXPECTED_STATE_DB.resolve():
            raise ValueError(f"state_db must be {EXPECTED_STATE_DB}; fallback paths are disabled")
        return value

    @field_validator("artifacts_dir")
    @classmethod
    def _validate_artifacts_dir(cls, value: Path) -> Path:
        if value.resolve() != EXPECTED_ARTIFACTS_DIR.resolve():
            raise ValueError(f"artifacts_dir must be {EXPECTED_ARTIFACTS_DIR}; fallback paths are disabled")
        return value

    # Gmail
    gmail_enabled: bool = True
    gmail_metadata_only: bool = False
    gmail_page_limit: int = Field(default=10, ge=1, le=100)
    gws_path: str = "/usr/local/bin/gws"
    gws_user_id: str = "me"

    # Sessions
    sessions_enabled: bool = True
    included_session_types: list[str] = ["bot_room", "cron", "webhook"]

    # Collection
    collection_timeout: int = 300  # seconds
    max_json_size: int = 100 * 1024  # 100 KB -> artifact

    # Normal window mode only; CLI bootstrap is disabled and requires existing checkpoints.
    bootstrap_policy: str = "lookback"


class RunConfig(BaseModel):
    """Runtime parameters for a single collection run."""

    cutoff_at: int  # Unix timestamp
    checkpoints: dict[str, int]  # {"hour": ts, "day": ts, "week": ts}
    exclude_profiles: list[str] = []
    trigger_id: str | None = None
    run_id: str | None = None
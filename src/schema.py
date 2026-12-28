"""JSON Schema v1.0 models and validation."""
from datetime import datetime, timezone
from typing import Any, Literal
from pydantic import BaseModel, Field, field_validator
import json


class EventRef(BaseModel):
    message_id: str | None = None
    event_id: str | None = None
    task_id: str | None = None
    thread_id: str | None = None


class EventMetadata(BaseModel):
    unread: bool | None = None
    attachments: list[str] = []
    status: str | None = None


class Event(BaseModel):
    id: str = Field(..., description="Stable source-qualified ID, e.g. gmail:user@domain:msg-123 or hermes:profile:session:message")
    source: Literal["gmail", "hermes_sessions", "googlecalendar", "googledrive"]
    occurred_at: str = Field(..., description="ISO8601 UTC")
    version: int = Field(default=1, description="Event schema version")
    # Gmail-specific
    mailbox: str | None = Field(None, description="Verified Gmail mailbox identity (required for gmail source)")
    # Sessions-specific
    profile_id: str | None = None
    session_id: str | None = None
    session_type: str | None = None
    message_id: str | None = Field(None, description="Message ID within session (required for hermes_sessions source)")
    thread_id: str | None = None
    actor: str
    title: str
    content: str
    references: EventRef = Field(default_factory=EventRef)
    metadata: EventMetadata = Field(default_factory=EventMetadata)

    @field_validator("occurred_at", mode="before")
    @classmethod
    def _ensure_iso(cls, v: str | int) -> str:
        if isinstance(v, int):
            return datetime.fromtimestamp(v, tz=timezone.utc).isoformat().replace("+00:00", "Z")
        return v


class WindowInfo(BaseModel):
    status: Literal["not_due", "ready", "partial", "failed"]
    from_: str | None = Field(None, alias="from")
    to: str | None = None
    event_ids: list[str] = []

    class Config:
        populate_by_name = True


class SourceStatus(BaseModel):
    source: str
    status: Literal["ok", "partial", "failed"]
    complete: bool
    event_count: int
    error: str | None = None
    errors: list[str] = Field(default_factory=list)


class CollectorOutput(BaseModel):
    schema_version: str = "1.0"
    run_id: str
    coordinator_profile_id: str
    started_at: str
    cutoff_at: str
    trigger_id: str | None = None
    status: Literal["ok", "partial", "failed"] = "ok"
    windows: dict[str, WindowInfo]
    events: list[Event]
    sources: list[SourceStatus]
    errors: list[str] = []

    def to_json(self, indent: int | None = None) -> str:
        return self.model_dump_json(indent=indent, by_alias=True)

    def size_bytes(self) -> int:
        return len(self.to_json().encode("utf-8"))

    @classmethod
    def validate_json(cls, data: str) -> "CollectorOutput":
        return cls.model_validate_json(data)


# JSON Schema for external validation
JSON_SCHEMA = CollectorOutput.model_json_schema()


def validate_output(obj: dict) -> CollectorOutput:
    """Validate and return CollectorOutput."""
    return CollectorOutput.model_validate(obj)
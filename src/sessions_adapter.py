"""Hermes sessions adapter (read-only SQLite)."""
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.config import CollectorConfig, RunConfig
from src.schema import Event, EventMetadata, EventRef


class SessionsAdapter:
    """Collects events from other profiles' sessions."""

    SESSION_SOURCES = ("bot_room", "cron", "webhook")

    def __init__(self, config: CollectorConfig):
        self.config = config

    def collect(
        self, run: RunConfig, window_specs: dict[str, Any], profiles_root: Path
    ) -> tuple[list[Event], dict[str, Any]]:
        """
        Collect session events for all READY windows.

        Returns:
            (events, source_status)
        """
        if not self.config.sessions_enabled:
            return [], {"source": "hermes_sessions", "status": "ok", "complete": True, "event_count": 0}

        ready_windows = {
            w: spec for w, spec in window_specs.items()
            if spec.status.value == "ready"
        }
        if not ready_windows:
            return [], {"source": "hermes_sessions", "status": "ok", "complete": True, "event_count": 0}

        earliest_from = min(spec.from_ts for spec in ready_windows.values())
        latest_to = max(spec.to_ts for spec in ready_windows.values())

        events = []
        total_count = 0
        errors = []

        # Iterate profiles
        for profile_dir in profiles_root.iterdir():
            if not profile_dir.is_dir():
                continue
            profile_name = profile_dir.name
            if profile_name in run.exclude_profiles:
                continue

            state_db = profile_dir / "state.db"
            if not state_db.is_file():
                errors.append(f"{profile_name}: state.db missing or not a file")
                continue

            try:
                profile_events = self._collect_profile(
                    profile_name, state_db, earliest_from, latest_to
                )
                events.extend(profile_events)
                total_count += len(profile_events)
            except Exception as e:
                errors.append(f"{profile_name}: {e}")

        # Assign events to windows
        window_event_ids = {w: [] for w in ready_windows}
        for event in events:
            occurred = int(datetime.fromisoformat(event.occurred_at.replace("Z", "+00:00")).timestamp())
            for window, spec in ready_windows.items():
                if spec.from_ts <= occurred < spec.to_ts:
                    window_event_ids[window].append(event.id)

        status = "ok" if not errors else "partial"
        return events, {
            "source": "hermes_sessions",
            "status": status,
            "complete": len(errors) == 0,
            "event_count": total_count,
            "errors": errors,
        }

    def _collect_profile(
        self, profile_name: str, state_db: Path, from_ts: int, to_ts: int
    ) -> list[Event]:
        events = []

        # Read-only connection
        uri = f"file:{state_db}?mode=ro"
        conn = sqlite3.connect(uri, uri=True)
        conn.row_factory = sqlite3.Row

        try:
            # Get sessions matching our criteria
            # Hermes schema: sessions.id, sessions.source, sessions.started_at, sessions.profile_name
            placeholders = ",".join("?" * len(self.SESSION_SOURCES))
            sessions_query = f"""
                SELECT id, source, started_at, title, profile_name
                FROM sessions
                WHERE source IN ({placeholders})
                  AND started_at < ?
            """
            sessions = conn.execute(
                sessions_query, (*self.SESSION_SOURCES, to_ts)
            ).fetchall()

            for sess in sessions:
                session_id = str(sess["id"])
                source = sess["source"]
                session_started = sess["started_at"]
                # Use profile_name from session if available, else use directory name
                session_profile = sess["profile_name"] or profile_name

                # Get messages for this session
                # Hermes schema: messages.id, messages.session_id, messages.role, messages.timestamp, messages.content, messages.tool_name, messages.tool_call_id
                msgs = conn.execute(
                    """
                    SELECT id, role, timestamp, tool_name, content,
                           tool_call_id
                    FROM messages
                    WHERE session_id = ?
                      AND timestamp >= ? AND timestamp < ?
                    ORDER BY timestamp
                    """,
                    (session_id, from_ts, to_ts),
                ).fetchall()

                for msg in msgs:
                    event = self._message_to_event(
                        session_profile, session_id, source, msg
                    )
                    if event:
                        events.append(event)

        finally:
            conn.close()

        return events

    def _message_to_event(
        self, profile_name: str, session_id: str, session_type: str, msg: sqlite3.Row
    ) -> Event | None:
        timestamp = msg["timestamp"]
        role = msg["role"]
        content = msg["content"] or ""
        tool_name = msg["tool_name"]
        tool_call_id = msg["tool_call_id"]
        message_id = str(msg["id"]) if msg["id"] else None

        # Build title
        if tool_name:
            title = f"{role}: {tool_name}"
        else:
            title = f"{role}: message"

        # Build references
        refs = EventRef()
        if tool_call_id:
            refs.event_id = tool_call_id
        if message_id:
            refs.message_id = message_id

        # Metadata
        metadata = EventMetadata()

        # Source-qualified event ID: hermes:{profile}:{session}:{message_id}
        if not message_id:
            return None
        event_id = f"hermes:{profile_name}:{session_id}:{message_id}"

        return Event(
            id=event_id,
            source="hermes_sessions",
            version=1,
            profile_id=profile_name,
            session_id=session_id,
            session_type=session_type,
            message_id=message_id,
            occurred_at=datetime.fromtimestamp(timestamp, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
            actor=role,
            title=title[:200],
            content=content[:5000],
            references=refs,
            metadata=metadata,
        )
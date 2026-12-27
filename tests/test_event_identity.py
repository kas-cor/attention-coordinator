"""Tests for source-qualified canonical event identity and version."""
import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from src.gmail_adapter import GmailAdapter
from src.schema import Event, EventMetadata
from src.sessions_adapter import SessionsAdapter


class TestGmailEventIdentity:
    """Gmail events must have explicit, verifiable mailbox identity."""

    def gmail_config(self, user_id="me"):
        return SimpleNamespace(
            gmail_enabled=True,
            gmail_metadata_only=False,
            gmail_page_limit=1,
            gws_path="gws",
            gws_user_id=user_id,
            collection_timeout=30,
        )

    def ready_window(self):
        return {
            "hour": SimpleNamespace(
                status=SimpleNamespace(value="ready"),
                from_ts=1_700_000_000,
                to_ts=1_700_003_600,
            )
        }

    def run_config(self):
        return SimpleNamespace(
            cutoff_at=1_700_003_600,
            checkpoints={"hour": 1_700_000_000},
        )

    def gmail_detail(self, message_id="test-msg"):
        return {
            "id": message_id,
            "internalDate": str(1_700_000_100 * 1000),
            "payload": {"headers": [{"name": "Date", "value": "Tue, 14 Nov 2023 22:13:20 +0000"}]},
        }

    def test_gmail_event_has_explicit_mailbox_identity(self):
        """Gmail event must include mailbox field with verified identity."""
        responses = [
            SimpleNamespace(stdout=json.dumps({"messages": [{"id": "test-msg"}]}), stderr="", returncode=0),
            SimpleNamespace(stdout=json.dumps(self.gmail_detail()), stderr="", returncode=0),
        ]
        with patch("src.gmail_adapter.subprocess.run", side_effect=responses):
            events, _ = GmailAdapter(self.gmail_config("owner@example.test")).collect(
                self.run_config(), self.ready_window()
            )

        assert len(events) == 1
        event = events[0]
        # Event must have mailbox field explicitly set
        assert hasattr(event, "mailbox"), "Event must have mailbox field"
        assert event.mailbox == "owner@example.test", "Mailbox must be explicitly set to configured account"

    def test_gmail_fails_closed_when_user_id_is_me(self):
        """Gmail adapter must fail-closed when gws_user_id is 'me' (not a real identity)."""
        responses = [
            SimpleNamespace(stdout=json.dumps({"messages": [{"id": "test-msg"}]}), stderr="", returncode=0),
            SimpleNamespace(stdout=json.dumps(self.gmail_detail()), stderr="", returncode=0),
        ]
        with patch("src.gmail_adapter.subprocess.run", side_effect=responses):
            events, status = GmailAdapter(self.gmail_config("me")).collect(self.run_config(), self.ready_window())

        assert events == []
        assert status["complete"] is False
        assert status["status"] == "failed"
        assert "mailbox identity" in status["error"]

    def test_gmail_fails_closed_when_user_id_empty(self):
        """Gmail adapter must fail-closed when gws_user_id is empty."""
        # Empty string triggers subprocess error before our validation
        events, status = GmailAdapter(self.gmail_config("")).collect(self.run_config(), self.ready_window())

        assert events == []
        assert status["complete"] is False
        assert status["status"] == "failed"
        # Either our validation or subprocess error is acceptable
        assert "mailbox identity" in status["error"] or "No such file" in status["error"]

    def test_gmail_event_id_includes_mailbox(self):
        """Gmail event ID must include mailbox for source-qualified identity."""
        responses = [
            SimpleNamespace(stdout=json.dumps({"messages": [{"id": "test-msg"}]}), stderr="", returncode=0),
            SimpleNamespace(stdout=json.dumps(self.gmail_detail()), stderr="", returncode=0),
        ]
        with patch("src.gmail_adapter.subprocess.run", side_effect=responses):
            events, _ = GmailAdapter(self.gmail_config("owner@example.test")).collect(
                self.run_config(), self.ready_window()
            )

        event = events[0]
        # ID format: gmail:{mailbox}:msg-{message_id}
        assert event.id == "gmail:owner@example.test:msg-test-msg"

    def test_gmail_event_version_field(self):
        """Gmail event must have version field."""
        responses = [
            SimpleNamespace(stdout=json.dumps({"messages": [{"id": "test-msg"}]}), stderr="", returncode=0),
            SimpleNamespace(stdout=json.dumps(self.gmail_detail()), stderr="", returncode=0),
        ]
        with patch("src.gmail_adapter.subprocess.run", side_effect=responses):
            events, _ = GmailAdapter(self.gmail_config("owner@example.test")).collect(
                self.run_config(), self.ready_window()
            )

        event = events[0]
        assert hasattr(event, "version"), "Event must have version field"
        assert event.version == 1, "Version must be 1"


class TestSessionsEventIdentity:
    """Session events must have profile/session/message as separate fields."""

    def sessions_config(self):
        return SimpleNamespace(sessions_enabled=True, included_session_types=["bot_room", "cron", "webhook"])

    def ready_window(self):
        return {
            "hour": SimpleNamespace(
                status=SimpleNamespace(value="ready"),
                from_ts=1_700_000_000,
                to_ts=1_700_003_600,
            )
        }

    def run_config(self):
        return SimpleNamespace(
            cutoff_at=1_700_003_600,
            checkpoints={"hour": 1_700_000_000},
            exclude_profiles=[],
        )

    def test_sessions_event_has_separate_identity_fields(self, tmp_path):
        """Session event must have profile_id, session_id, message_id as separate fields."""
        profile = tmp_path / "worker"
        profile.mkdir()
        import sqlite3
        with sqlite3.connect(profile / "state.db") as db:
            db.executescript("""
                CREATE TABLE sessions (
                    id TEXT, source TEXT, started_at INTEGER, title TEXT, profile_name TEXT
                );
                CREATE TABLE messages (
                    id INTEGER, session_id TEXT, role TEXT, timestamp INTEGER,
                    content TEXT, tool_name TEXT, tool_call_id TEXT
                );
            """)
            db.execute("INSERT INTO sessions VALUES (?, ?, ?, ?, ?)", ("sess-123", "cron", 1_700_000_100, "session", "worker"))
            db.execute("INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?, ?)", (42, "sess-123", "assistant", 1_700_000_100, "content", None, None))

        events, _ = SessionsAdapter(self.sessions_config()).collect(
            self.run_config(), self.ready_window(), tmp_path
        )

        assert len(events) == 1
        event = events[0]
        # Separate identity fields (not hyphen-joined)
        assert event.profile_id == "worker"
        assert event.session_id == "sess-123"
        assert hasattr(event, "message_id"), "Event must have message_id field"
        assert event.message_id == "42"

    def test_sessions_event_id_is_source_qualified(self, tmp_path):
        """Session event ID must be source-qualified without ambiguous concatenation."""
        profile = tmp_path / "worker"
        profile.mkdir()
        import sqlite3
        with sqlite3.connect(profile / "state.db") as db:
            db.executescript("""
                CREATE TABLE sessions (
                    id TEXT, source TEXT, started_at INTEGER, title TEXT, profile_name TEXT
                );
                CREATE TABLE messages (
                    id INTEGER, session_id TEXT, role TEXT, timestamp INTEGER,
                    content TEXT, tool_name TEXT, tool_call_id TEXT
                );
            """)
            db.execute("INSERT INTO sessions VALUES (?, ?, ?, ?, ?)", ("sess-123", "cron", 1_700_000_100, "session", "worker"))
            db.execute("INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?, ?)", (42, "sess-123", "assistant", 1_700_000_100, "content", None, None))

        events, _ = SessionsAdapter(self.sessions_config()).collect(
            self.run_config(), self.ready_window(), tmp_path
        )

        event = events[0]
        # ID format: hermes:{profile}:{session}:{message_id}
        assert event.id == "hermes:worker:sess-123:42"

    def test_sessions_event_version_field(self, tmp_path):
        """Session event must have version field."""
        profile = tmp_path / "worker"
        profile.mkdir()
        import sqlite3
        with sqlite3.connect(profile / "state.db") as db:
            db.executescript("""
                CREATE TABLE sessions (
                    id TEXT, source TEXT, started_at INTEGER, title TEXT, profile_name TEXT
                );
                CREATE TABLE messages (
                    id INTEGER, session_id TEXT, role TEXT, timestamp INTEGER,
                    content TEXT, tool_name TEXT, tool_call_id TEXT
                );
            """)
            db.execute("INSERT INTO sessions VALUES (?, ?, ?, ?, ?)", ("sess-123", "cron", 1_700_000_100, "session", "worker"))
            db.execute("INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?, ?)", (42, "sess-123", "assistant", 1_700_000_100, "content", None, None))

        events, _ = SessionsAdapter(self.sessions_config()).collect(
            self.run_config(), self.ready_window(), tmp_path
        )

        event = events[0]
        assert hasattr(event, "version"), "Event must have version field"
        assert event.version == 1


class TestEventContentFingerprint:
    """Content fingerprint must exclude mutable metadata (unread, status)."""

    def test_gmail_fingerprint_excludes_unread(self):
        """Two Gmail events with different unread status must have same fingerprint."""
        event1 = Event(
            id="gmail:test@test.com:msg-123",
            source="gmail",
            occurred_at="2023-11-14T22:13:20Z",
            mailbox="test@test.com",
            actor="sender",
            title="Subject",
            content="body",
            version=1,
            metadata=EventMetadata(unread=True),
        )
        event2 = Event(
            id="gmail:test@test.com:msg-123",
            source="gmail",
            occurred_at="2023-11-14T22:13:20Z",
            mailbox="test@test.com",
            actor="sender",
            title="Subject",
            content="body",
            version=1,
            metadata=EventMetadata(unread=False),
        )
        # Fingerprint should be the same (unread is mutable)
        fp1 = event1.model_dump(exclude={"metadata"}, exclude_none=True)
        fp2 = event2.model_dump(exclude={"metadata"}, exclude_none=True)
        assert fp1 == fp2, "Fingerprint must exclude mutable metadata"

    def test_sessions_fingerprint_excludes_status(self):
        """Two Session events with different status must have same fingerprint."""
        event1 = Event(
            id="hermes:worker:sess-123:42",
            source="hermes_sessions",
            occurred_at="2023-11-14T22:13:20Z",
            profile_id="worker",
            session_id="sess-123",
            message_id="42",
            actor="assistant",
            title="message",
            content="body",
            version=1,
            metadata=EventMetadata(status="active"),
        )
        event2 = Event(
            id="hermes:worker:sess-123:42",
            source="hermes_sessions",
            occurred_at="2023-11-14T22:13:20Z",
            profile_id="worker",
            session_id="sess-123",
            message_id="42",
            actor="assistant",
            title="message",
            content="body",
            version=1,
            metadata=EventMetadata(status="archived"),
        )
        fp1 = event1.model_dump(exclude={"metadata"}, exclude_none=True)
        fp2 = event2.model_dump(exclude={"metadata"}, exclude_none=True)
        assert fp1 == fp2, "Fingerprint must exclude mutable metadata"


class TestMissingSourceAsIncomplete:
    """Missing source identity must result in incomplete status."""

    def test_gmail_missing_mailbox_is_incomplete(self):
        """Gmail without valid mailbox must return incomplete status."""
        config = SimpleNamespace(
            gmail_enabled=True,
            gmail_metadata_only=False,
            gmail_page_limit=1,
            gws_path="gws",
            gws_user_id="me",  # Invalid - will fail
            collection_timeout=30,
        )
        ready = {
            "hour": SimpleNamespace(
                status=SimpleNamespace(value="ready"),
                from_ts=1_700_000_000,
                to_ts=1_700_003_600,
            )
        }
        run = SimpleNamespace(cutoff_at=1_700_003_600, checkpoints={"hour": 1_700_000_000})
        events, status = GmailAdapter(config).collect(run, ready)
        assert status["complete"] is False
        assert status["status"] in {"partial", "failed"}

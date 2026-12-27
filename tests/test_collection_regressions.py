"""Regression coverage for collection completeness and artifact status."""
import json
import sqlite3
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from src.artifacts import ArtifactManager
from src.config import RunConfig
from src.gmail_adapter import GmailAdapter
from src.schema import CollectorOutput, Event, SourceStatus, WindowInfo
from src.sessions_adapter import SessionsAdapter


FROM_TS = 1_700_000_000
TO_TS = FROM_TS + 3600


def ready_window():
    return {"hour": SimpleNamespace(status=SimpleNamespace(value="ready"),
                                    from_ts=FROM_TS, to_ts=TO_TS)}


def run_config():
    return RunConfig(cutoff_at=TO_TS, checkpoints={"hour": FROM_TS})


def test_messages_from_sessions_started_before_window_are_collected(tmp_path):
    profile = tmp_path / "worker"
    profile.mkdir()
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
        db.execute("INSERT INTO sessions VALUES (?, ?, ?, ?, ?)",
                   ("old", "cron", FROM_TS - 100, "old session", "worker"))
        db.executemany("INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?, ?)", [
            (1, "old", "assistant", FROM_TS - 1, "before", None, None),
            (2, "old", "assistant", FROM_TS, "in window", None, None),
            (3, "old", "assistant", TO_TS, "after", None, None),
        ])

    events, status = SessionsAdapter(SimpleNamespace(sessions_enabled=True)).collect(
        run_config(), ready_window(), tmp_path
    )

    assert [event.id for event in events] == ["hermes:worker:old:2"]
    assert status["complete"] is True
    assert status["event_count"] == 1


def gmail_config():
    return SimpleNamespace(gmail_enabled=True, gmail_metadata_only=False,
                           gmail_page_limit=1, gws_path="gws", gws_user_id="test@example.com",
                           collection_timeout=30)


def completed(stdout, returncode=0, stderr=""):
    return SimpleNamespace(stdout=json.dumps(stdout), returncode=returncode, stderr=stderr)


def gmail_detail(message_id):
    return {"id": message_id, "internalDate": str(FROM_TS * 1000), "payload": {"headers": [
        {"name": "Date", "value": "Tue, 14 Nov 2023 22:13:20 +0000"}
    ]}}


def test_gmail_page_limit_with_next_page_is_not_complete():
    responses = [
        completed({"messages": [{"id": "one"}], "nextPageToken": "more"}),
        completed(gmail_detail("one")),
    ]
    with patch("src.gmail_adapter.subprocess.run", side_effect=responses):
        events, status = GmailAdapter(gmail_config()).collect(run_config(), ready_window())

    assert [event.id for event in events] == ["gmail:test@example.com:msg-one"]
    assert status["complete"] is False
    assert status["status"] in {"partial", "failed"}


def test_gmail_failed_detail_is_not_complete():
    responses = [
        completed({"messages": [{"id": "one"}, {"id": "two"}]}),
        completed(gmail_detail("one")),
        completed({}, returncode=1, stderr="detail unavailable"),
    ]
    with patch("src.gmail_adapter.subprocess.run", side_effect=responses):
        events, status = GmailAdapter(gmail_config()).collect(run_config(), ready_window())

    assert [event.id for event in events] == ["gmail:test@example.com:msg-one"]
    assert status["complete"] is False
    assert status["status"] in {"partial", "failed"}


def test_gmail_complete_page_and_details_are_complete():
    responses = [completed({"messages": [{"id": "one"}]}), completed(gmail_detail("one"))]
    with patch("src.gmail_adapter.subprocess.run", side_effect=responses):
        events, status = GmailAdapter(gmail_config()).collect(run_config(), ready_window())

    assert [event.id for event in events] == ["gmail:test@example.com:msg-one"]
    assert status["complete"] is True
    assert status["status"] == "ok"


@pytest.mark.parametrize("status", ["partial", "failed", "ok"])
def test_large_artifact_manifest_preserves_collection_status(tmp_path, status):
    event = Event(id="gmail:test@example.com:msg-one", source="gmail", occurred_at=FROM_TS,
                  actor="sender", title="title", content="x" * 1000)
    output = CollectorOutput(
        run_id="fixture", coordinator_profile_id="coordinator",
        started_at="2023-11-14T22:13:20Z", cutoff_at="2023-11-14T23:13:20Z",
        status=status, windows={"hour": WindowInfo(status="ready", event_ids=[event.id])},
        events=[event], sources=[SourceStatus(source="gmail", status=status,
                                            complete=status == "ok", event_count=1)],
    )
    manager = ArtifactManager(SimpleNamespace(artifacts_dir=tmp_path, max_json_size=100))

    manifest, artifact_path = manager.maybe_store_artifact(output)

    assert artifact_path is not None
    assert manager.load_artifact(artifact_path) == output
    assert manifest.events == []
    assert manifest.windows["hour"].event_ids == []
    assert manifest.status == status
    assert manifest.sources == output.sources

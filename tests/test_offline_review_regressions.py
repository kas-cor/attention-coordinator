from google_fixtures import gmail_responses
"""Offline fail-closed regressions; all source responses are synthetic."""
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from src.gmail_adapter import GmailAdapter
from src.schema import SourceStatus
from src.sessions_adapter import SessionsAdapter
from src.config import RunConfig


def ready():
    return {"hour": SimpleNamespace(status=SimpleNamespace(value="ready"), from_ts=1700000000, to_ts=1700003600)}


def gmail():
    return GmailAdapter(SimpleNamespace(gmail_enabled=True, gmail_metadata_only=False, gmail_page_limit=1,
        gmail_mailbox="test@example.com", collection_timeout=30))


@pytest.mark.parametrize("body", ["", "null", "[]", "{}", '{"error":"oops"}', '{"messages":42}'])
def test_invalid_gmail_response_is_not_complete(body):
    response = SimpleNamespace(stdout=body, stderr="", returncode=0)
    with gmail_responses("test@example.com", [response]):
        _, status = gmail().collect(RunConfig(cutoff_at=1700003600, checkpoints={}), ready())
    assert not status["complete"]


def test_missing_profile_database_is_not_complete(tmp_path):
    (tmp_path / "worker").mkdir()
    _, status = SessionsAdapter(SimpleNamespace(sessions_enabled=True)).collect(
        RunConfig(cutoff_at=1700003600, checkpoints={}), ready(), tmp_path)
    assert not status["complete"]
    assert status["errors"]


def test_source_errors_survive_schema_serialization():
    status = SourceStatus(source="gmail", status="failed", complete=False, event_count=0, error="broken")
    assert "broken" in status.model_dump_json()
"""Synthetic offline regressions for Gmail completeness and artifact safety."""
import json
import os
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from src.artifacts import ArtifactManager
from src.config import RunConfig
from src.gmail_adapter import GmailAdapter
from src.schema import CollectorOutput

START, END = 1700000000, 1700003600


def adapter(metadata=False):
    return GmailAdapter(SimpleNamespace(gmail_enabled=True, gmail_metadata_only=metadata,
        gmail_page_limit=2, gws_path="gws", gws_user_id="test@example.com", collection_timeout=30))


def collect(detail, metadata=False):
    window = {"hour": SimpleNamespace(status=SimpleNamespace(value="ready"), from_ts=START, to_ts=END)}
    with patch.object(adapter_instance := adapter(metadata), "_fetch_messages", return_value=([detail], False)):
        return adapter_instance.collect(RunConfig(cutoff_at=END, checkpoints={}), window)


def message(internal=None, date="Tue, 14 Nov 2023 22:13:20 +0000"):
    result = {"id": "a", "payload": {"headers": [{"name": "Date", "value": date}]}}
    if internal is not None:
        result["internalDate"] = internal
    return result


def test_internal_date_is_authoritative_over_date_header():
    events, status = collect(message(str((START + 10) * 1000), "Tue, 14 Nov 2023 00:00:00 +0000"))
    assert len(events) == 1
    assert events[0].occurred_at == "2023-11-14T22:13:30Z"
    assert status["complete"]


def test_missing_internal_date_cannot_claim_completeness():
    _, status = collect(message())
    assert not status["complete"]


@pytest.mark.parametrize("msg", [message("bad"), message(None, "bad"), message(None, "Tue, 14 Nov 2023 22:13:20")])
def test_unusable_date_is_incomplete_not_silently_dropped(msg):
    events, status = collect(msg)
    assert not events
    assert not status["complete"]


def test_metadata_mode_paginates_all_messages():
    responses = [SimpleNamespace(stdout=json.dumps({"messages": [{"id": "a"}, {"id": "b"}]}), stderr="", returncode=0),
                 SimpleNamespace(stdout=json.dumps(message(str(START * 1000))), stderr="", returncode=0),
                 SimpleNamespace(stdout=json.dumps({**message(str(START * 1000)), "id": "b"}), stderr="", returncode=0)]
    with patch("src.gmail_adapter.subprocess.run", side_effect=responses) as proc:
        events, status = adapter(True).collect(RunConfig(cutoff_at=END, checkpoints={}),
            {"hour": SimpleNamespace(status=SimpleNamespace(value="ready"), from_ts=START, to_ts=END)})
    assert len(events) == 2 and status["complete"]
    assert "--page-all" in proc.call_args_list[0].args[0]
    params = json.loads(proc.call_args_list[0].args[0][-1])
    assert params["maxResults"] == 500


def test_query_includes_utc_day_start_despite_gmail_date_timezone():
    instance = adapter()
    window = {"hour": SimpleNamespace(status=SimpleNamespace(value="ready"), from_ts=START, to_ts=END)}
    with patch.object(instance, "_fetch_messages", return_value=([], False)) as fetch:
        instance.collect(RunConfig(cutoff_at=END, checkpoints={}), window)
    assert "after:2023/11/13" in fetch.call_args.args[0]


def output(run_id="r"):
    return CollectorOutput(run_id=run_id, coordinator_profile_id="c", started_at="2023-11-14T22:13:20Z",
        cutoff_at="2023-11-14T23:13:20Z", status="ok", windows={}, events=[], sources=[])


def test_load_artifact_rejects_paths_outside_directory(tmp_path):
    root = tmp_path / "artifacts"
    manager = ArtifactManager(SimpleNamespace(artifacts_dir=root, max_json_size=100))
    outside = tmp_path / "outside.json"
    outside.write_text(output().to_json())
    with pytest.raises((ValueError, PermissionError)):
        manager.load_artifact(str(outside))
    (root / "link.json").symlink_to(outside)
    with pytest.raises((ValueError, PermissionError, OSError)):
        manager.load_artifact(str(root / "link.json"))


def test_collision_does_not_overwrite_existing_artifact(tmp_path):
    manager = ArtifactManager(SimpleNamespace(artifacts_dir=tmp_path, max_json_size=100))
    with patch("src.artifacts.uuid.uuid4", return_value=SimpleNamespace(hex="same")):
        _, path = manager.maybe_store_artifact(output("same"))
        original = open(path).read()
        with pytest.raises(FileExistsError):
            manager.maybe_store_artifact(output("same"))
    assert open(path).read() == original


def test_new_artifact_directory_is_private(tmp_path):
    root = tmp_path / "private"
    old = os.umask(0)
    try:
        manager = ArtifactManager(SimpleNamespace(artifacts_dir=root, max_json_size=100))
        _, path = manager.maybe_store_artifact(output())
    finally:
        os.umask(old)
    assert root.stat().st_mode & 0o777 == 0o700
    assert os.stat(path).st_mode & 0o777 == 0o600

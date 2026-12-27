import json
import hashlib
import sqlite3
from types import SimpleNamespace

import pytest

from src.checkpoints import CheckpointStore
from src import recovery


def setup_run(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    windows = {'hour': {'status': 'ready', 'from': '1970-01-01T00:01:00Z', 'to': '1970-01-01T00:02:00Z', 'event_ids': []}}
    store.set_checkpoint('hour', 60)
    store.create_run('r', 't', 120, windows)
    artifact = {'schema_version': '1.0', 'run_id': 'r', 'trigger_id': 't', 'cutoff_at': '1970-01-01T00:02:00Z', 'started_at': '1970-01-01T00:02:00Z', 'coordinator_profile_id': 'test', 'status': 'ok', 'windows': windows, 'events': [], 'sources': [{'source': 'fake', 'status': 'ok', 'complete': True, 'event_count': 0}], 'errors': []}
    path = tmp_path / 'artifact.json'
    path.write_text(json.dumps(artifact))
    store.update_run_status('r', 'collected', result_path=str(path), result_sha256=hashlib.sha256(path.read_bytes()).hexdigest())
    return store, artifact


def test_resume_loads_collected_artifact_without_sources(tmp_path):
    store, artifact = setup_run(tmp_path)
    loaded = recovery.load_collected_artifact(store, 'r')
    assert loaded.run_id == artifact['run_id']
    assert store.get_run('r')['status'] == 'collected'


def test_finalization_is_atomic_and_detects_checkpoint_conflict(tmp_path):
    store, _ = setup_run(tmp_path)
    store.set_checkpoint('hour', 61)
    with pytest.raises(ValueError, match='checkpoint'):
        recovery.finalize_collected_artifact(store, 'r', [])
    assert store.get_checkpoint('hour') == 61
    assert store.get_run('r')['status'] == 'collected'
    store.set_checkpoint('hour', 60)
    recovery.finalize_collected_artifact(store, 'r', [])
    assert store.get_checkpoint('hour') == 120
    assert store.get_run('r')['status'] == 'committed'
    with store._conn() as conn:
        assert conn.execute("select status from triggers where trigger_id='t'").fetchone()[0] == 'processed'
    with pytest.raises(ValueError):
        recovery.finalize_collected_artifact(store, 'r', [])


def test_uncertain_external_effect_is_never_replayed(tmp_path):
    from test_overlapping_windows import EVENT, prepare
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.set_checkpoint('hour', 60)
    finding = prepare(store, tmp_path, 'r', 'hour', 60, 120, EVENT)
    recovery.finalize_collected_artifact(store, 'r', [finding])
    calls = []
    def uncertain():
        calls.append('sent')
        raise TimeoutError('outcome unknown')
    with pytest.raises(TimeoutError):
        recovery.execute_effect_once(store, 'r', finding['finding_id'], 'notification', uncertain)
    with pytest.raises(ValueError, match='effect'):
        recovery.execute_effect_once(store, 'r', finding['finding_id'], 'notification', uncertain)
    assert calls == ['sent']


def test_unaccounted_event_cannot_advance_checkpoint(tmp_path):
    store, artifact = setup_run(tmp_path)
    artifact['events'] = [{'id': 'gmail:1', 'source': 'gmail', 'occurred_at': '1970-01-01T00:01:30Z', 'actor': 'a', 'title': 't', 'content': 'x'}]
    artifact['windows']['hour']['event_ids'] = ['gmail:1']
    artifact['sources'] = [{'source': 'gmail', 'status': 'ok', 'complete': True, 'event_count': 1}]
    (tmp_path / 'artifact.json').write_text(json.dumps(artifact))
    with store._conn() as conn:
        conn.execute("UPDATE runs SET result_sha256=? WHERE run_id='r'", (hashlib.sha256((tmp_path / 'artifact.json').read_bytes()).hexdigest(),))
    with pytest.raises(ValueError, match='events'):
        recovery.finalize_collected_artifact(store, 'r', [])
    assert store.get_run('r')['status'] == 'collected'


def test_findings_events_and_checkpoint_commit_together(tmp_path):
    store, artifact = setup_run(tmp_path)
    artifact['events'] = [{'id': 'gmail:1', 'source': 'gmail', 'occurred_at': '1970-01-01T00:01:30Z', 'actor': 'a', 'title': 't', 'content': 'x'}]
    artifact['windows']['hour']['event_ids'] = ['gmail:1']
    artifact['sources'] = [{'source': 'gmail', 'status': 'ok', 'complete': True, 'event_count': 1}]
    (tmp_path / 'artifact.json').write_text(json.dumps(artifact))
    with store._conn() as conn:
        conn.execute("UPDATE runs SET result_sha256=? WHERE run_id='r'", (hashlib.sha256((tmp_path / 'artifact.json').read_bytes()).hexdigest(),))
    finding = {'finding_id': 'f', 'run_id': 'r', 'dedup_key': 'd', 'window': 'hour', 'source': 'gmail', 'source_event_id': 'gmail:1'}
    with pytest.raises(sqlite3.IntegrityError):
        recovery.finalize_collected_artifact(store, 'r', [finding, finding])
    assert store.get_finding('f') is None
    assert not store.is_event_processed('gmail:1')
    assert store.get_checkpoint('hour') == 60
    recovery.finalize_collected_artifact(store, 'r', [finding])
    assert store.get_finding('f')['run_id'] == 'r'
    assert store.is_event_processed('gmail:1')
    assert store.get_checkpoint('hour') == 120


@pytest.mark.parametrize('mutation', ['run', 'cutoff', 'window', 'status', 'incomplete'])
def test_artifact_mismatch_is_rejected(tmp_path, mutation):
    store, artifact = setup_run(tmp_path)
    if mutation == 'run':
        artifact['run_id'] = 'other'
    elif mutation == 'cutoff':
        artifact['cutoff_at'] = '1970-01-01T00:02:01Z'
    elif mutation == 'window':
        artifact['windows']['hour']['from'] = '1970-01-01T00:00:59Z'
    elif mutation == 'status':
        artifact['status'] = 'partial'
    else:
        artifact['sources'][0]['complete'] = False
    (tmp_path / 'artifact.json').write_text(json.dumps(artifact))
    with pytest.raises(ValueError):
        recovery.load_collected_artifact(store, 'r')
    assert store.get_run('r')['status'] == 'collected'

import hashlib
import json
from types import SimpleNamespace

import pytest

from src.checkpoints import CheckpointStore
from src.recovery import finalize_collected_artifact, execute_effect_once


EVENT = {'id': 'gmail:1', 'source': 'gmail', 'occurred_at': '1970-01-01T00:01:30Z', 'actor': 'a', 'title': 't', 'content': 'original'}


def prepare(store, directory, name, window, start, cutoff, event):
    iso = lambda n: f'1970-01-01T00:{n // 60:02d}:{n % 60:02d}Z'
    windows = {window: {'status': 'ready', 'from': iso(start), 'to': iso(cutoff), 'event_ids': [event['id']]}}
    store.create_run(name, 't-' + name, cutoff, windows)
    artifact = {'schema_version': '1.0', 'run_id': name, 'trigger_id': 't-' + name, 'cutoff_at': iso(cutoff), 'started_at': iso(cutoff), 'coordinator_profile_id': 'test', 'status': 'ok', 'windows': windows, 'events': [event], 'sources': [{'source': 'gmail', 'status': 'ok', 'complete': True, 'event_count': 1}], 'errors': []}
    path = directory / (name + '.json')
    path.write_text(json.dumps(artifact))
    store.update_run_status(name, 'collected', result_path=str(path), result_sha256=hashlib.sha256(path.read_bytes()).hexdigest())
    return {'finding_id': 'f-' + name, 'run_id': name, 'dedup_key': 'd-' + name, 'window': window, 'source': 'gmail', 'source_event_id': event['id']}


def test_overlapping_sequential_windows_commit_once_and_suppress_effect(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    for window in ('hour', 'day', 'week'):
        store.set_checkpoint(window, 60)
    calls = []
    for name, window, cutoff in [('one', 'hour', 120), ('two', 'day', 180), ('three', 'week', 240)]:
        finding = prepare(store, tmp_path, name, window, 60, cutoff, EVENT)
        finalize_collected_artifact(store, name, [finding])
        assert store.get_checkpoint(window) == cutoff
        assert store.get_run(name)['status'] == 'committed'
        if name == 'one':
            execute_effect_once(store, name, finding['finding_id'], 'notification', lambda: calls.append('sent') or True)
    with store._conn() as conn:
        assert conn.execute('select count(*) from findings').fetchone()[0] == 1
        assert conn.execute('select count(*) from processed_events').fetchone()[0] == 1
        assert conn.execute('select count(*) from recovery_effects').fetchone()[0] == 1
    with pytest.raises(ValueError, match='effect'):
        execute_effect_once(store, 'three', 'f-one', 'notification', lambda: calls.append('duplicate') or True)
    with pytest.raises(ValueError):
        execute_effect_once(store, 'three', 'f-three', 'notification', lambda: calls.append('duplicate-new-id') or True)
    assert calls == ['sent']


def test_changed_event_rolls_back_entire_later_run(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.set_checkpoint('hour', 60)
    store.set_checkpoint('day', 60)
    first = prepare(store, tmp_path, 'one', 'hour', 60, 120, EVENT)
    finalize_collected_artifact(store, 'one', [first])
    changed = dict(EVENT, content='changed')
    second = prepare(store, tmp_path, 'two', 'day', 60, 180, changed)
    with pytest.raises(ValueError, match='event'):
        finalize_collected_artifact(store, 'two', [second])
    assert store.get_checkpoint('day') == 60
    assert store.get_run('two')['status'] == 'collected'
    with store._conn() as conn:
        assert conn.execute('select count(*) from findings').fetchone()[0] == 1
        assert conn.execute("select status from triggers where trigger_id='t-two'").fetchone()[0] == 'accepted'


@pytest.mark.parametrize('mutation', ['unknown', 'version', 'orphan'])
def test_unverifiable_identity_blocks_checkpoint(tmp_path, mutation):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.set_checkpoint('hour', 60)
    store.set_checkpoint('day', 60)
    finalize_collected_artifact(store, 'one', [prepare(store, tmp_path, 'one', 'hour', 60, 120, EVENT)])
    with store._conn() as conn:
        if mutation == 'unknown':
            conn.execute('delete from processed_event_identity')
        elif mutation == 'version':
            conn.execute('update processed_event_identity set version=2')
        else:
            conn.execute('delete from processed_events')
    second = prepare(store, tmp_path, 'two', 'day', 60, 180, EVENT)
    with pytest.raises(ValueError, match='event identity'):
        finalize_collected_artifact(store, 'two', [second])
    assert store.get_checkpoint('day') == 60
    assert store.get_run('two')['status'] == 'collected'
    with store._conn() as conn:
        assert conn.execute('select count(*) from findings').fetchone()[0] == 1

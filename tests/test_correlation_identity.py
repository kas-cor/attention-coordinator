import os
import sys
import hashlib
import json
import multiprocessing
from types import SimpleNamespace

import pytest

from src.checkpoints import CheckpointStore
from src.notify_adapter import UnifiedNotifyAdapter
from src.notify_correlation import enqueue_once


def test_profile_binding_prevents_cross_profile_retry(tmp_path):
    root = tmp_path / 'root'
    one = root / 'profiles' / 'one'
    two = root / 'profiles' / 'two'
    one.mkdir(parents=True)
    two.mkdir(parents=True)
    cli = os.environ['TEST_UNIFIED_NOTIFY_CLI']
    first = UnifiedNotifyAdapter([sys.executable, cli], one)
    second = UnifiedNotifyAdapter([sys.executable, cli], two)
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.create_run('r', 't', 120, {})
    store.update_run_status('r', 'collected', result_path='/fixture', result_sha256='a' * 64)
    payload = {'category': 'needs_owner', 'source': 'test', 'source_id': 'r', 'title': 'test', 'body': 'test'}
    result = enqueue_once(store, 'r', 'a' * 64, payload, first)
    with store._conn() as conn:
        row = conn.execute('select origin_profile, queue_sha256 from notify_correlations').fetchone()
        assert tuple(row) == ('one', hashlib.sha256(str(root / 'data' / 'unified-notify.sqlite3').encode()).hexdigest())
    assert enqueue_once(store, 'r', 'a' * 64, payload, first)['id'] == result['id']
    with pytest.raises(ValueError, match='identity|binding|correlation'):
        enqueue_once(store, 'r', 'a' * 64, payload, second)


def test_different_shared_root_rejected(tmp_path):
    cli = os.environ['TEST_UNIFIED_NOTIFY_CLI']
    homes = [tmp_path / name / 'profiles' / 'same' for name in ('a', 'b')]
    for home in homes:
        home.mkdir(parents=True)
    adapters = [UnifiedNotifyAdapter([sys.executable, cli], home) for home in homes]
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.create_run('r', 't', 120, {})
    store.update_run_status('r', 'collected', result_path='/fixture', result_sha256='a' * 64)
    payload = {'category': 'needs_owner', 'source': 'test', 'source_id': 'r', 'title': 'test', 'body': 'test'}
    enqueue_once(store, 'r', 'a' * 64, payload, adapters[0])
    with pytest.raises(ValueError, match='identity'):
        enqueue_once(store, 'r', 'a' * 64, payload, adapters[1])
    assert not (tmp_path / 'b' / 'data' / 'unified-notify.sqlite3').exists()


def _worker(db, profile, entered, release, results):
    class Queue:
        def correlation_identity(self):
            return (profile, '/synthetic/queue')
        def enqueue(self, payload):
            entered.set()
            if not release.wait(10):
                raise TimeoutError()
            return {'id': 'fixture-id', 'inserted': True, 'status': 'pending'}
    try:
        store = CheckpointStore(SimpleNamespace(state_db=db))
        enqueue_once(store, 'r', 'a' * 64, {'source_id': 'r'}, Queue())
        results.put('ok')
    except Exception as exc:
        results.put(type(exc).__name__ + ':' + str(exc))


def test_concurrent_conflicting_process_cannot_enqueue(tmp_path):
    db = tmp_path / 'state.db'
    store = CheckpointStore(SimpleNamespace(state_db=db))
    store.create_run('r', 't', 120, {})
    store.update_run_status('r', 'collected', result_path='/fixture', result_sha256='a' * 64)
    ctx = multiprocessing.get_context('spawn')
    entered, release, other_entered = ctx.Event(), ctx.Event(), ctx.Event()
    results = ctx.Queue()
    first = ctx.Process(target=_worker, args=(db, 'one', entered, release, results))
    first.start()
    try:
        assert entered.wait(10)
        second = ctx.Process(target=_worker, args=(db, 'two', other_entered, release, results))
        second.start()
        second.join(10)
        assert second.exitcode == 0
        assert 'identity' in results.get(timeout=2)
        assert not other_entered.is_set()
    finally:
        release.set()
        first.join(10)
    assert first.exitcode == 0
    assert results.get(timeout=2) == 'ok'


def test_legacy_verified_row_without_identity_is_rejected(tmp_path):
    db = tmp_path / 'state.db'
    store = CheckpointStore(SimpleNamespace(state_db=db))
    store.create_run('r', 't', 120, {})
    store.update_run_status('r', 'collected', result_path='/fixture', result_sha256='a' * 64)
    payload = {'source_id': 'r'}
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()).hexdigest()
    with store._conn() as conn:
        conn.execute('CREATE TABLE notify_correlations (run_id TEXT PRIMARY KEY, artifact_sha256 TEXT NOT NULL, payload_sha256 TEXT NOT NULL, status TEXT NOT NULL, notification_id TEXT, verified_insert INTEGER)')
        conn.execute('INSERT INTO notify_correlations VALUES (?,?,?,?,?,?)', ('r', 'a' * 64, digest, 'enqueued', 'old-id', 1))
    class Queue:
        def correlation_identity(self):
            return ('fixture', '/synthetic/queue')
        def enqueue(self, payload):
            pytest.fail('legacy row must not enqueue')
    with pytest.raises(ValueError, match='legacy|identity'):
        enqueue_once(store, 'r', 'a' * 64, payload, Queue())


def test_identity_changes_during_enqueue_stays_uncertain(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.create_run('r', 't', 120, {})
    store.update_run_status('r', 'collected', result_path='/fixture', result_sha256='a' * 64)
    class Queue:
        profile = 'one'
        def correlation_identity(self):
            return (self.profile, '/synthetic/queue')
        def enqueue(self, payload):
            self.profile = 'two'
            return {'id': 'fixture-id', 'inserted': True}
    with pytest.raises(ValueError, match='uncertain'):
        enqueue_once(store, 'r', 'a' * 64, {'source_id': 'r'}, Queue())
    with store._conn() as conn:
        row = conn.execute('select status, notification_id, origin_profile from notify_correlations').fetchone()
        assert tuple(row) == ('uncertain', None, 'one')

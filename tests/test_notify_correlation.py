import sqlite3
from types import SimpleNamespace

import pytest
from src.checkpoints import CheckpointStore
from src.notify_correlation import enqueue_once


class Queue:
    def correlation_identity(self):
        return ('fixture', '/fixture/queue')

    def __init__(self, fail=False):
        self.calls = 0
        self.fail = fail
    def enqueue(self, item):
        self.calls += 1
        if self.fail:
            raise TimeoutError('unknown')
        return {'id': 'notification-1', 'status': 'pending', 'inserted': True}


def test_enqueue_persists_id_and_does_not_repeat(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.create_run('r', 't', 120, {})
    store.update_run_status('r', 'collected', result_path='/fixture', result_sha256='a' * 64)
    queue = Queue()
    payload = {'source_id': 'r', 'body': 'approve?'}
    assert enqueue_once(store, 'r', 'a' * 64, payload, queue)['id'] == 'notification-1'
    assert enqueue_once(store, 'r', 'a' * 64, payload, queue)['id'] == 'notification-1'
    assert queue.calls == 1
    with pytest.raises(ValueError):
        enqueue_once(store, 'r', 'b' * 64, payload, queue)
    with pytest.raises(ValueError):
        enqueue_once(store, 'r', 'a' * 64, {'source_id': 'r', 'body': 'changed'}, queue)


def test_unknown_outcome_blocks_resend_after_restart(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.create_run('r', 't', 120, {})
    store.update_run_status('r', 'collected', result_path='/fixture', result_sha256='a' * 64)
    queue = Queue(fail=True)
    with pytest.raises(TimeoutError):
        enqueue_once(store, 'r', 'a' * 64, {'source_id': 'r'}, queue)
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    with pytest.raises(ValueError, match='uncertain'):
        enqueue_once(store, 'r', 'a' * 64, {'source_id': 'r'}, queue)
    assert queue.calls == 1

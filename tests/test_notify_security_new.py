from types import SimpleNamespace

import pytest

from src.checkpoints import CheckpointStore
from src.notify_correlation import enqueue_once


def test_unverified_existing_notification_remains_uncertain(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.create_run('r', 't', 120, {})
    store.update_run_status('r', 'collected', result_path='/fixture', result_sha256='a' * 64)

    class ForeignQueue:
        def correlation_identity(self):
            return ('fixture', '/fixture/queue')

        def enqueue(self, payload):
            return {'id': 'foreign', 'status': 'pending', 'inserted': False}

    with pytest.raises(ValueError, match='uncertain'):
        enqueue_once(store, 'r', 'a' * 64, {'source_id': 'r'}, ForeignQueue())
    with store._conn() as conn:
        row = conn.execute('SELECT status, notification_id FROM notify_correlations').fetchone()
        assert tuple(row) == ('uncertain', None)


def test_oversized_final_body_does_not_record_intent(flow):
    from src.agent_workflow import enqueue_questions
    store, manager, analysis, adapter, _ = flow
    analysis['questions'] = [{'finding_id': 'f', 'title': 'Question', 'body': 'x' * 3500}]
    with pytest.raises(ValueError):
        enqueue_questions(store, manager, analysis, adapter)
    with store._conn() as conn:
        tables = conn.execute("SELECT count(*) FROM sqlite_master WHERE name='notify_correlations'").fetchone()[0]
        if tables:
            assert conn.execute('SELECT count(*) FROM notify_correlations').fetchone()[0] == 0


from test_offline_consumer_flow import flow
from test_resume_collected_cli import collected


def test_legacy_success_correlation_is_not_trusted(tmp_path):
    import hashlib
    import json
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.create_run('r', 't', 120, {})
    store.update_run_status('r', 'collected', result_path='/fixture', result_sha256='a' * 64)
    payload = {'source_id': 'r'}
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()).hexdigest()
    with store._conn() as conn:
        conn.execute('CREATE TABLE notify_correlations (run_id TEXT PRIMARY KEY, artifact_sha256 TEXT NOT NULL, payload_sha256 TEXT NOT NULL, status TEXT NOT NULL, notification_id TEXT)')
        conn.execute('INSERT INTO notify_correlations VALUES (?,?,?,?,?)', ('r', 'a' * 64, digest, 'enqueued', 'foreign'))
    class Queue:
        def correlation_identity(self):
            return ('fixture', '/fixture/queue')

        def enqueue(self, payload):
            pytest.fail('legacy correlation must not be resent')
    with pytest.raises(ValueError, match='uncertain|legacy'):
        enqueue_once(store, 'r', 'a' * 64, payload, Queue())

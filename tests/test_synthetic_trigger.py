"""Exercise synthetic trigger commit, rollback and replay without external effects."""
import hashlib
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from src.artifacts import ArtifactManager
from src.offline_consumer import run_offline
from test_resume_collected_cli import collected


def setup_flow(collected):
    store, directory, path, _ = collected
    manager = ArtifactManager(SimpleNamespace(artifacts_dir=directory, max_json_size=0), read_only=True)
    analysis = {'run_id': 'r', 'artifact_sha256': hashlib.sha256(path.read_bytes()).hexdigest(),
                'confirmed': True, 'findings': [{'finding_id': 'f', 'run_id': 'r',
                'dedup_key': 'd', 'window': 'hour', 'source': 'gmail', 'source_event_id': 'gmail:fixture@example.test:msg-1'}]}
    adapter = Mock()
    adapter.correlation_identity.return_value = ('fixture', '/fixture/queue')
    adapter.enqueue.return_value = {'id': 's1', 'status': 'pending', 'inserted': True}
    receipt = Mock()
    receipt.verified_receipt.side_effect = lambda expected: {**expected, 'receipt_id': 'rx1', 'decision': 'approve'}
    return store, manager, analysis, adapter, receipt


def test_synthetic_trigger_basic(collected):
    store, manager, analysis, adapter, receipt = setup_flow(collected)
    result = run_offline(store, manager, analysis, adapter, receipt)
    assert result['status'] == 'committed'
    assert store.get_checkpoint('hour') == 120
    assert store.is_event_processed('gmail:fixture@example.test:msg-1')
    with store._conn() as conn:
        assert conn.execute('select count(*) from synthetic_actions').fetchone()[0] == 1
        assert conn.execute('select status from triggers where trigger_id=?', ('t',)).fetchone()[0] == 'processed'
    adapter.enqueue.assert_called_once()
    assert adapter.correlation_identity.call_count == 2
    receipt.verified_receipt.assert_called_once()


def test_synthetic_trigger_replay_and_rollbacks(collected):
    store, manager, analysis, adapter, receipt = setup_flow(collected)
    for invalid in ({'decision': 'deny'}, {'analysis_sha256': '0' * 64}):
        receipt.verified_receipt.side_effect = lambda expected, invalid=invalid: {**expected, 'receipt_id': 'rx1', 'decision': 'approve', **invalid}
        with pytest.raises(ValueError, match='receipt'):
            run_offline(store, manager, analysis, adapter, receipt)
        assert store.get_checkpoint('hour') == 60
        assert not store.is_event_processed('gmail:fixture@example.test:msg-1')
        with store._conn() as conn:
            assert conn.execute("select count(*) from sqlite_master where type='table' and name='synthetic_actions'").fetchone()[0] == 0
            assert conn.execute('select status from triggers where trigger_id=?', ('t',)).fetchone()[0] != 'processed'
    receipt.verified_receipt.side_effect = lambda expected: {**expected, 'receipt_id': 'rx1', 'decision': 'approve'}
    assert run_offline(store, manager, analysis, adapter, receipt)['status'] == 'committed'
    assert store.get_checkpoint('hour') == 120
    assert store.is_event_processed('gmail:fixture@example.test:msg-1')
    with pytest.raises(ValueError):
        run_offline(store, manager, analysis, adapter, receipt)
    adapter.enqueue.assert_called_once()
    with store._conn() as conn:
        assert conn.execute('select count(*) from synthetic_actions').fetchone()[0] == 1
        assert conn.execute('select status from triggers where trigger_id=?', ('t',)).fetchone()[0] == 'processed'
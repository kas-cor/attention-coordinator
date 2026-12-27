import hashlib
import os
import socket
import sys
from types import SimpleNamespace

import pytest

from src.artifacts import ArtifactManager
from src.notify_adapter import UnifiedNotifyAdapter
from src.offline_consumer import run_offline
from test_resume_collected_cli import collected


class FixtureReceipt:
    def __init__(self, mutate=None):
        self.mutate = mutate

    def verified_receipt(self, expected):
        receipt = dict(expected, receipt_id='fixture-receipt-1', decision='approve')
        if self.mutate:
            self.mutate(receipt)
        return receipt


@pytest.fixture
def flow(tmp_path, collected, monkeypatch):
    cli = os.environ['TEST_UNIFIED_NOTIFY_CLI']
    store, directory, path, artifact = collected
    home = tmp_path / 'synthetic-home'
    home.mkdir()
    guard = tmp_path / 'network-guard'
    guard.mkdir()
    (guard / 'sitecustomize.py').write_text('import socket\ndef blocked(*a, **k): raise RuntimeError("network forbidden")\nsocket.socket.connect = blocked\nsocket.socket.connect_ex = blocked\n')
    monkeypatch.setenv('PYTHONPATH', str(guard))
    def blocked(*args, **kwargs):
        raise RuntimeError('network forbidden')
    monkeypatch.setattr(socket.socket, 'connect', blocked)
    monkeypatch.setattr(socket.socket, 'connect_ex', blocked)
    manager = ArtifactManager(SimpleNamespace(artifacts_dir=directory, max_json_size=0), read_only=True)
    adapter = UnifiedNotifyAdapter([sys.executable, cli], home)
    analysis = {'run_id': 'r', 'artifact_sha256': hashlib.sha256(path.read_bytes()).hexdigest(), 'confirmed': True,
                'findings': [{'finding_id': 'f', 'run_id': 'r', 'dedup_key': 'd', 'window': 'hour', 'source': 'gmail', 'source_event_id': 'gmail:fixture@example.test:msg-1'}]}
    return store, manager, analysis, adapter, path


def test_end_to_end_fixture_flow(flow):
    store, manager, analysis, adapter, path = flow
    result = run_offline(store, manager, analysis, adapter, FixtureReceipt())
    assert result['status'] == 'committed'
    assert adapter.status(result['notification_id'])['status'] == 'pending'
    assert store.get_checkpoint('hour') == 120
    assert store.is_event_processed('gmail:fixture@example.test:msg-1')
    with store._conn() as conn:
        assert conn.execute('select count(*) from synthetic_actions').fetchone()[0] == 1
        assert conn.execute('select status from triggers where trigger_id=?', ('t',)).fetchone()[0] == 'processed'
    with pytest.raises(ValueError):
        run_offline(store, manager, analysis, adapter, FixtureReceipt())


@pytest.mark.parametrize('case', ['unconfirmed', 'digest', 'finding', 'artifact'])
def test_invalid_analysis_never_enqueues(flow, case):
    store, manager, analysis, adapter, path = flow
    if case == 'unconfirmed': analysis['confirmed'] = False
    if case == 'digest': analysis['artifact_sha256'] = '0' * 64
    if case == 'finding': analysis['findings'][0]['source_event_id'] = 'wrong'
    if case == 'artifact': path.write_text('tampered')
    with pytest.raises((ValueError, KeyError)):
        run_offline(store, manager, analysis, adapter, FixtureReceipt())
    assert not (adapter.home and __import__('pathlib').Path(adapter.home, 'data', 'unified-notify.sqlite3').exists())
    assert store.get_checkpoint('hour') == 60


@pytest.mark.parametrize('field,value', [('notification_id', 'foreign'), ('analysis_sha256', '0'*64), ('artifact_sha256', '0'*64), ('run_id', 'foreign'), ('decision', 'deny'), ('receipt_id', '')])
def test_untrusted_receipt_fails_closed_and_retry_does_not_enqueue(flow, field, value):
    store, manager, analysis, adapter, path = flow
    with pytest.raises(ValueError):
        run_offline(store, manager, analysis, adapter, FixtureReceipt(lambda r: r.update({field: value})))
    assert store.get_checkpoint('hour') == 60
    with store._conn() as conn:
        row = conn.execute('select * from notify_correlations').fetchone()
        original = row['notification_id']
        assert row['status'] == 'enqueued'
    result = run_offline(store, manager, analysis, adapter, FixtureReceipt())
    assert result['notification_id'] == original


def test_no_receipt_adapter_fails_closed(flow):
    store, manager, analysis, adapter, path = flow
    with pytest.raises(ValueError, match='receipt'):
        run_offline(store, manager, analysis, adapter)
    assert store.get_run('r')['status'] == 'collected'


def test_uncertain_enqueue_blocks_retry(flow):
    store, manager, analysis, adapter, path = flow
    class Broken:
        def correlation_identity(self):
            return adapter.correlation_identity()

        def enqueue(self, item):
            raise OSError('uncertain')
    with pytest.raises(OSError):
        run_offline(store, manager, analysis, Broken(), FixtureReceipt())
    with pytest.raises(ValueError, match='uncertain'):
        run_offline(store, manager, analysis, adapter, FixtureReceipt())
    assert store.get_checkpoint('hour') == 60


def test_commit_failure_rolls_back_action(flow):
    store, manager, analysis, adapter, path = flow
    def conflict(receipt):
        store.set_checkpoint('hour', 61)
    with pytest.raises(ValueError, match='checkpoint'):
        run_offline(store, manager, analysis, adapter, FixtureReceipt(conflict))
    assert store.get_run('r')['status'] == 'collected'
    with store._conn() as conn:
        assert conn.execute("select count(*) from sqlite_master where name='synthetic_actions'").fetchone()[0] == 0
        assert conn.execute('select count(*) from findings').fetchone()[0] == 0
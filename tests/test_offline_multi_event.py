import copy
import hashlib
import json
import threading

import pytest

from src.offline_consumer import run_offline
from test_offline_consumer_flow import flow, FixtureReceipt
from test_resume_collected_cli import collected


def test_multiple_new_events_share_one_verified_delivery(flow):
    store, manager, analysis, adapter, path = flow
    artifact = json.loads(path.read_text())
    event = copy.deepcopy(artifact['events'][0])
    event.update(id='gmail:fixture@example.test:msg-2', references={'message_id': '2'})
    artifact['events'].append(event)
    artifact['windows']['hour']['event_ids'].append(event['id'])
    artifact['sources'][0]['event_count'] = 2
    path.write_text(json.dumps(artifact))
    finding = copy.deepcopy(analysis['findings'][0])
    finding.update(finding_id='f2', dedup_key='d2', source_event_id='gmail:fixture@example.test:msg-2')
    analysis['findings'].append(finding)
    analysis['artifact_sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
    with store._conn() as conn:
        conn.execute('UPDATE runs SET result_sha256=? WHERE run_id=?', (analysis['artifact_sha256'], 'r'))
    result = run_offline(store, manager, analysis, adapter, FixtureReceipt())
    assert result['status'] == 'committed'
    with store._conn() as conn:
        rows = conn.execute('SELECT notification_id FROM event_notifications').fetchall()
    assert len(rows) == 2
    assert {row['notification_id'] for row in rows} == {result['notification_id']}
    assert store.is_event_processed('gmail:fixture@example.test:msg-1')
    assert store.is_event_processed('gmail:fixture@example.test:msg-2')


def test_multi_retry_reuses_delivery_and_rechecks_receipt(flow):
    store, manager, analysis, adapter, path = flow
    artifact = json.loads(path.read_text())
    event = copy.deepcopy(artifact['events'][0])
    event.update(id='gmail:fixture@example.test:msg-2', references={'message_id': '2'})
    artifact['events'].append(event)
    artifact['windows']['hour']['event_ids'].append(event['id'])
    artifact['sources'][0]['event_count'] = 2
    path.write_text(json.dumps(artifact))
    finding = copy.deepcopy(analysis['findings'][0])
    finding.update(finding_id='f2', dedup_key='d2', source_event_id='gmail:fixture@example.test:msg-2')
    analysis['findings'].append(finding)
    analysis['artifact_sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
    with store._conn() as conn:
        conn.execute('UPDATE runs SET result_sha256=? WHERE run_id=?', (analysis['artifact_sha256'], 'r'))
    with pytest.raises(ValueError, match='receipt'):
        run_offline(store, manager, analysis, adapter, FixtureReceipt(lambda r: r.update(decision='deny')))
    with store._conn() as conn:
        original = conn.execute('SELECT notification_id FROM notify_correlations').fetchone()[0]
    result = run_offline(store, manager, analysis, adapter, FixtureReceipt())
    assert result['notification_id'] == original
    assert result['status'] == 'committed'


@pytest.mark.parametrize('collision', [False, True])
def test_mixed_events_and_unsafe_collision(flow, collision):
    store, manager, analysis, adapter, path = flow
    first = run_offline(store, manager, analysis, adapter, FixtureReceipt())
    artifact = json.loads(path.read_text())
    artifact.update(run_id='r2', trigger_id='t2')
    artifact['windows'] = {'day': artifact['windows']['hour']}
    if collision:
        artifact['events'][0]['content'] = 'unsafe changed content'
    new_event = copy.deepcopy(artifact['events'][0])
    new_event.update(id='gmail:fixture@example.test:msg-2', references={'message_id': '2'})
    artifact['events'].append(new_event)
    artifact['windows']['day']['event_ids'].append('gmail:fixture@example.test:msg-2')
    artifact['sources'][0]['event_count'] = 2
    store.set_checkpoint('day', 60)
    store.create_run('r2', 't2', 120, artifact['windows'])
    second_path = path.parent / 'second.json'
    second_path.write_text(json.dumps(artifact))
    sha = hashlib.sha256(second_path.read_bytes()).hexdigest()
    store.update_run_status('r2', 'collected', result_path=str(second_path), result_sha256=sha)
    second = copy.deepcopy(analysis)
    second.update(run_id='r2', artifact_sha256=sha)
    second['findings'][0].update(run_id='r2', finding_id='f2', window='day')
    new_finding = copy.deepcopy(second['findings'][0])
    new_finding.update(finding_id='f3', dedup_key='d3', source_event_id='gmail:fixture@example.test:msg-2')
    second['findings'].append(new_finding)
    class Receipt:
        def verified_receipt(self, expected):
            assert expected['notification_id'] != first['notification_id']
            return dict(expected, receipt_id='second-receipt', decision='approve')
    if collision:
        with pytest.raises(ValueError):
            run_offline(store, manager, second, adapter, Receipt())
        with store._conn() as conn:
            assert conn.execute("SELECT COUNT(*) FROM event_notifications WHERE run_id='r2'").fetchone()[0] == 0
        assert store.get_run('r2')['status'] == 'collected'
    else:
        result = run_offline(store, manager, second, adapter, Receipt())
        assert result['status'] == 'committed'
        assert store.is_event_processed('gmail:fixture@example.test:msg-2')
        with store._conn() as conn:
            assert conn.execute('SELECT COUNT(*) FROM event_notifications').fetchone()[0] == 2


def test_racing_retry_never_sends_twice_or_commits_twice(flow):
    store, manager, analysis, adapter, _ = flow
    entered, release = threading.Event(), threading.Event()
    failures = []
    sends = []
    class Counting:
        def correlation_identity(self):
            return adapter.correlation_identity()
        def enqueue(self, payload):
            sends.append(payload)
            return adapter.enqueue(payload)
    class BlockingReceipt:
        def verified_receipt(self, expected):
            entered.set()
            assert release.wait(10)
            return dict(expected, receipt_id='first', decision='approve')
    def worker():
        try:
            run_offline(store, manager, analysis, Counting(), BlockingReceipt())
        except Exception as exc:
            failures.append(exc)
    thread = threading.Thread(target=worker)
    thread.start()
    try:
        assert entered.wait(10)
        result = run_offline(store, manager, analysis, Counting(), FixtureReceipt())
        assert result['status'] == 'committed'
    finally:
        release.set()
        thread.join(10)
    assert not thread.is_alive()
    assert len(failures) == 1
    assert len(sends) == 1
    with store._conn() as conn:
        assert conn.execute('SELECT COUNT(*) FROM synthetic_actions').fetchone()[0] == 1
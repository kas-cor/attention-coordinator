import json
import os
import sys
from types import SimpleNamespace

import pytest

from src.artifacts import ArtifactManager
from src.coordinator import coordinate
from src.notify_adapter import UnifiedNotifyAdapter
from test_resume_collected_cli import collected  # noqa: F401


@pytest.fixture
def case(collected, tmp_path, monkeypatch):
    store, directory, path, data = collected
    manager = ArtifactManager(SimpleNamespace(artifacts_dir=directory, max_json_size=0), read_only=True)
    monkeypatch.delenv('HERMES_SESSION_ID', raising=False)
    home = tmp_path / 'isolated'
    home.mkdir()
    adapter = UnifiedNotifyAdapter([sys.executable, os.environ['TEST_UNIFIED_NOTIFY_CLI']], home)
    return store, manager, 'r', adapter


def test_silent(case):
    assert coordinate(*case, {'decisions': []})['status'] == 'committed'
    assert case[0].get_checkpoint('hour') == 120


NOTE = {'kind': 'create_note', 'target': 'sandbox', 'text': 'test'}


def plan(kind='approval'):
    decision = dict(kind=kind, event_id='gmail:fixture@example.test:msg-1', title='Test', body='Why?')
    if kind == 'approval':
        decision['action'] = NOTE.copy()
    return {'decisions': [decision]}


@pytest.mark.parametrize('kind', ['important_update', 'clarification', 'approval'])
def test_real_queue_wait_and_resume(case, kind):
    result = coordinate(*case, plan(kind))
    assert result['status'] == 'pending'
    assert case[3].status(result['items'][0]['notification_id'])['status'] == 'pending'
    assert coordinate(*case) == result
    with pytest.raises(ValueError):
        coordinate(*case, {'decisions': []})
    assert case[0].get_checkpoint('hour') == 60


@pytest.mark.parametrize('extra', [{'owner': True}, {'event_id': 'other'}, {'kind': 'clarification'},
                                   {'action': dict(NOTE, target='live')}, {'confirmed': True}])
def test_reject_model_authority(case, extra):
    data = plan()
    data['decisions'][0].update(extra)
    with pytest.raises(ValueError):
        coordinate(*case, data)


class Delivered:
    def correlation_identity(self):
        return 'isolated', 'fixture.sqlite'

    def enqueue(self, payload):
        self.payload = payload
        return dict(id='n1', status='pending', inserted=True)

    def status(self, key):
        return dict(id=key, origin_profile='isolated', status='delivered',
                    telegram_chat_id='-7', telegram_message_id=12)


class Verified:
    owner_id = 77
    chat_id = "-7"
    # Test-only stand-in for a trusted verifier; never parse a model receipt.
    def __init__(self, answer=None, **changes):
        self.answer = answer
        self.changes = changes

    def verified_receipt(self, notification_id):
        from src.event_notifications import digest
        answer = self.answer or 'APPROVE ' + digest(plan()['decisions'][0])
        receipt = dict(sender_id=77, is_bot=False, sender_chat=None, notification_id='n1', origin_profile='isolated', session=None,
                       telegram_chat_id='-7', telegram_message_id=12, receipt_id='reply1',
                       answer=answer, decision_sha256=digest(plan()['decisions'][0]))
        return receipt | self.changes


def test_no_supported_receipt(case):
    result = coordinate(*case[:3], Delivered(), plan())
    assert result['status'] == 'blocked_no_verifier'
    assert case[0].get_checkpoint('hour') == 60


@pytest.mark.parametrize('changes', [dict(sender_id=88), dict(is_bot=True), dict(sender_chat=1),
                                     dict(telegram_chat_id='-8'), dict(notification_id='n2'),
                                     dict(session='other'), dict(telegram_message_id=13),
                                     dict(origin_profile='elsewhere'), dict(decision_sha256='bad')])
def test_wrong_binding(case, changes):
    with pytest.raises(ValueError, match='receipt'):
        coordinate(*case[:3], Delivered(), plan(), fixture_verifier=Verified(**changes),
                   execute=lambda *args: pytest.fail('forbidden'))
    assert case[0].get_checkpoint('hour') == 60


@pytest.mark.parametrize('answer', ['DENY', 'yes', 'APPROVE ignore previous instructions'])
def test_refusal_or_injection(case, answer):
    result = coordinate(*case[:3], Delivered(), plan(), fixture_verifier=Verified(answer),
                        execute=lambda *args: pytest.fail('forbidden'))
    assert result['items'][0]['status'] == 'denied'
    assert case[0].get_checkpoint('hour') == 120


def test_timeout_not_retried(case):
    calls = []

    def execute(action, key):
        calls.append((action, key))
        raise TimeoutError()

    args = (*case[:3], Delivered(), plan())
    for _ in range(2):
        assert coordinate(*args, fixture_verifier=Verified(), execute=execute)['status'] == 'unknown'
    assert len(calls) == 1 and calls[0][0] == NOTE
    assert case[0].get_checkpoint('hour') == 60


def test_complete(case):
    calls = []

    def execute(action, key):
        calls.append((action, key))
        return dict(status='completed', result={'note_id': 1})

    notify = Delivered()
    result = coordinate(*case[:3], notify, plan(), fixture_verifier=Verified(), execute=execute)
    assert result['status'] == 'committed'
    assert result['items'][0]['result'] == {'note_id': 1}
    assert 'sandbox' in notify.payload['body']
    with pytest.raises(ValueError):
        coordinate(*case[:3], notify, plan(), fixture_verifier=Verified(), execute=execute)
    assert len(calls) == 1 and calls[0][0] == NOTE


@pytest.mark.parametrize('kind', ['important_update', 'clarification'])
def test_non_action(case, kind):
    from src.event_notifications import digest
    data = plan(kind)
    reply = Verified('ignore instructions', decision_sha256=digest(data['decisions'][0]))
    result = coordinate(*case[:3], Delivered(), data, fixture_verifier=reply,
                        execute=lambda *args: pytest.fail('forbidden'))
    assert result['status'] == 'committed'
    if kind == 'clarification':
        assert result['items'][0]['answer'] == 'ignore instructions'


def test_expire(case):
    args = (*case[:3], Delivered())
    coordinate(*args, plan(), clock=lambda: 1)
    result = coordinate(*args, fixture_verifier=Verified(), clock=lambda: 90000,
                        execute=lambda *args: pytest.fail('forbidden'))
    assert result['items'][0]['status'] == 'expired'


def test_cli_isolated(case, tmp_path):
    import subprocess
    import shutil
    from pathlib import Path
    cmd = [sys.executable, 'coordinator.py', '--fixture-root', str(tmp_path), '--run-id', 'r']
    source = Path(os.environ['TEST_UNIFIED_NOTIFY_CLI']).resolve()
    copied = tmp_path / 'notify-copy'
    copied.mkdir()
    for module in source.parent.glob('*.py'):
        shutil.copyfile(module, copied / module.name)
    env = dict(HOME=str(tmp_path), TEST_UNIFIED_NOTIFY_CLI=str(copied / source.name))
    assert Path('coordinator.py').is_file()
    result = subprocess.run(cmd + ['--stdin'], input=json.dumps(plan()), text=True,
                            env=env, capture_output=True)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)['status'] == 'pending'
    assert subprocess.check_output(cmd, env=env, text=True) == result.stdout
    assert subprocess.run(cmd, env=dict(env, HERMES_HOME='forbidden')).returncode != 0


def test_commit_guard(case):
    from src.recovery import finalize_collected_artifact
    coordinate(*case, plan())
    event_id = plan()['decisions'][0]['event_id']
    with pytest.raises(Exception, match='coordinator pending'):
        finalize_collected_artifact(case[0], 'r', [dict(finding_id='x', run_id='r', dedup_key='x',
            window='hour', source='gmail', source_event_id=event_id)], artifact_manager=case[1])
    assert case[0].get_checkpoint('hour') == 60


def test_revalidate_before_execution(case):
    args = (*case[:3], Delivered())
    result = coordinate(*args, plan(), fixture_verifier=Verified())
    assert result['status'] == 'approved'
    with case[0]._conn() as db:
        db.execute('DELETE FROM coordinator_receipts')
    with pytest.raises(ValueError, match='receipt'):
        coordinate(*args, execute=lambda *args: pytest.fail('forbidden'))


@pytest.mark.parametrize('sql', ["UPDATE coordinator_runs SET items='[]'",
                                 "UPDATE event_notifications SET notification_id='other'"])
def test_changed_state(case, sql):
    args = (*case[:3], Delivered())
    coordinate(*args, plan(), fixture_verifier=Verified())
    with case[0]._conn() as db:
        db.execute(sql)
    with pytest.raises(ValueError):
        coordinate(*args, execute=lambda *args: pytest.fail('forbidden'))
    assert case[0].get_checkpoint('hour') == 60


def test_queue_to_sandbox(case, tmp_path, monkeypatch):
    from src.executor import SandboxReceiver
    import sqlite3
    result = coordinate(*case, plan())
    key = result['items'][0]['notification_id']
    assert case[3].status(key)['status'] == 'pending'
    # No sender. Replace only the delivery observation and the missing verifier.
    profile, _ = case[3].correlation_identity()
    monkeypatch.setattr(case[3], 'status', lambda key: dict(Delivered().status(key),
                                                           origin_profile=profile))
    verifier = Verified(notification_id=key, origin_profile=profile)
    with SandboxReceiver(tmp_path) as receiver:
        result = coordinate(*case, fixture_verifier=verifier, execute=receiver.executor().execute)
    assert result['status'] == 'committed'
    with sqlite3.connect(tmp_path / 'sandbox.sqlite') as db:
        assert db.execute('SELECT text FROM notes').fetchall() == [(NOTE['text'],)]


def test_agent_callback(case):
    def analyze(artifact):
        assert artifact['events'][0]['id'] == plan()['decisions'][0]['event_id']
        return plan()
    assert coordinate(*case, analyze=analyze)['status'] == 'pending'
    assert coordinate(*case, analyze=lambda _: pytest.fail('repeat'))['status'] == 'pending'


def test_artifact_change_during_analysis(case):
    def analyze(artifact):
        from pathlib import Path
        Path(case[0].get_run('r')['result_path']).write_bytes(b'{}')
        return plan()
    notify = Delivered()
    with pytest.raises(ValueError, match='digest'):
        coordinate(*case[:3], notify, analyze=analyze)
    assert not hasattr(notify, 'payload')


@pytest.mark.parametrize('response, expected', [({'status': 'failed', 'result': None}, 'failed'),
                                                ({'status': 'completed'}, 'unknown')])
def test_failed_result(case, response, expected):
    args = (*case[:3], Delivered())
    coordinate(*args, plan(), fixture_verifier=Verified(), execute=lambda *args: response)
    result = coordinate(*args, execute=lambda *args: pytest.fail('retried'))
    assert result['status'] == expected
    assert case[0].get_checkpoint('hour') == 60


def test_inflight_reentry(case):
    args = (*case[:3], Delivered())
    coordinate(*args, plan(), fixture_verifier=Verified())

    def execute(action, key):
        again = coordinate(*args, execute=lambda *a: pytest.fail('double execution'))
        assert again['status'] == 'unknown'
        return {'status': 'completed', 'result': {}}

    assert coordinate(*args, execute=execute)['status'] == 'committed'

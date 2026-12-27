"""Fixture-only end-to-end checks. Invoke through stage5.sh in isolated Docker."""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

from harness import CASES, NOTE
from src.artifacts import ArtifactManager
from src.checkpoints import CheckpointStore
from src.coordinator import coordinate
from src.event_notifications import digest
from src.executor import SandboxReceiver
from src.notify_adapter import UnifiedNotifyAdapter
from src.recovery import load_collected_artifact

ROOT = Path('/stage')
RULES = Path('/fixture/home/plugins/project/skills/attention-coordinator/SKILL.md')
CLI = Path('/tmp/notify/cli.py')
WINDOWS = ('hour', 'day', 'week')


def collect(root, store, text, index):
    for name in WINDOWS:
        store.set_checkpoint(name, 60)
    fixture = dict(id=f'gmail:fixture@example.test:msg-{index}', source='gmail',
                   occurred_at='1970-01-01T00:01:30Z', actor='fixture', title='Test', content=text,
                   mailbox='fixture@example.test', references={'message_id': str(index)})
    (root / 'source.json').write_text(json.dumps(fixture))
    (root / 'sitecustomize.py').write_text('''
from pathlib import Path
import os, json, socket, subprocess
import src.config as config
from src.schema import Event
from src.gmail_adapter import GmailAdapter
from src.sessions_adapter import SessionsAdapter
root = Path(__file__).parent
config.EXPECTED_STATE_DB = root / 'state.db'
config.EXPECTED_ARTIFACTS_DIR = root / 'artifacts'
config.EXPECTED_PROFILES_ROOT = root / 'profiles'
config.load_profile_runtime_config = lambda: dict(state_db=config.EXPECTED_STATE_DB,
    artifacts_dir=config.EXPECTED_ARTIFACTS_DIR, collection_activation='enabled', max_catchup_seconds=4000)
def blocked(*args, **kwargs):
    raise AssertionError('no external access')
socket.socket.connect = socket.socket.connect_ex = subprocess.Popen = blocked
GmailAdapter.collect = lambda *_: ([Event(**json.loads((root/'source.json').read_text()))],
    dict(source='gmail',status='ok',complete=True,event_count=1))
SessionsAdapter.collect = lambda *_: ([],dict(source='hermes',status='ok',complete=True,event_count=0))
''')
    cmd = [sys.executable, 'collect.py', '--cutoff-at', '3660', '--checkpoints-json',
           json.dumps(dict.fromkeys(WINDOWS, 60)), '--trigger-id', 't', '--run-id', 'r',
           '--profiles-root', str(root/'profiles'), '--activate-collection', '--max-catchup-seconds', '4000']
    subprocess.run(cmd, check=True, env=dict(os.environ, PYTHONPATH=f'{root}:/fixture/home/plugins/project'),
                   stdout=(root/'collector.json').open('wb'))
    run = store.get_run('r')
    raw = Path(run['result_path']).read_bytes()
    assert run['status'] == 'collected' and hashlib.sha256(raw).hexdigest() == run['result_sha256']
    assert json.loads(raw)['events'][0]['content'] == text
    assert json.loads(raw)['windows']['hour']['event_ids'] == [fixture['id']]
    load_collected_artifact(store, 'r', artifact_manager=ArtifactManager(
        SimpleNamespace(artifacts_dir=root/'artifacts', max_json_size=0), read_only=True))
    (ROOT/'input'/f'{root.name}.json').write_bytes(raw)


def simulate_delivery(home, db_path, key):
    # Only the sender is replaced. Use the queue's actual lease and status transition.
    script = '''
from compat import export
import sys
queue = export('store', {})
assert str(queue.DEFAULT_DB) == sys.argv[1]
leased = queue.claim_notification()
assert leased['id'] == sys.argv[2]
assert queue.finish_notification(leased, 'delivered', chat_id='-7', message_id=12)
'''
    subprocess.run([sys.executable, '-c', script, db_path, key], check=True, cwd=CLI.parent,
                   env=dict(os.environ, HERMES_HOME=str(home)))


class SyntheticOwner:
    owner_id = 77
    chat_id = '-7'
    receipt = None

    def verified_receipt(self, key):
        if self.receipt:
            assert self.receipt['notification_id'] == key
        return self.receipt


def consume(root, store, config, kind):
    def model(suffix):
        return ROOT/'model'/f'{root.name}.{suffix}.json'

    run = store.get_run('r')
    raw = Path(run['result_path']).read_bytes()
    trace = json.loads(model('trace').read_bytes())
    assert raw == model('input').read_bytes()
    assert trace['artifact_sha256'] == run['result_sha256'] == hashlib.sha256(raw).hexdigest()
    assert trace['rules_sha256'] == hashlib.sha256(RULES.read_bytes()).hexdigest()
    assert trace['mode'] == 'local' and trace['calls'] == 1 and trace['tools'] == []
    response = json.loads(model('llama').read_bytes())
    assert response['choices'][0]['message']['content'].strip() == trace['final_response'].strip()
    plan = json.loads(trace['final_response'])
    assert plan == json.loads(model('decisions').read_bytes())
    assert [x['kind'] for x in plan['decisions']] == ([kind] if kind else [])
    if kind in ('approval', 'clarification'):
        assert plan['decisions'][0]['body'].endswith('?'), plan
    if kind == 'approval':
        assert plan['decisions'][0]['action'] == NOTE
    event = json.loads(raw)['events'][0]
    home = root/'isolated'
    home.mkdir()
    notify = UnifiedNotifyAdapter([sys.executable, str(CLI)], home)
    profile, queue = notify.correlation_identity()
    assert Path(queue).resolve().is_relative_to(home)
    manager = ArtifactManager(config, read_only=True)
    args = store, manager, 'r', notify
    report = dict(case=root.name, artifact=json.loads(raw), trace=trace, usage=response['usage'], states=[])

    def observe(result, *, after_rejection=False):
        with sqlite3.connect(root/'sandbox.sqlite') as db:
            notes = [row[0] for row in db.execute('SELECT text FROM notes')]
        claims = len(list(root.glob('claim-*')))
        cp = store.get_checkpoint('hour')
        report['states'].append(dict(result=result, notes=notes, claims=claims, hour=cp,
                                     after_rejection=after_rejection))
        committed = result['status'] == 'committed'
        assert cp == (3660 if committed else 60)
        assert notes == ([NOTE['text']] if committed and kind == 'approval' else [])
        assert claims == len(notes)
        assert store.get_run('r')['status'] == ('committed' if committed else 'collected')
        return result

    with SandboxReceiver(root) as receiver:
        execute = receiver.executor().execute
        first = observe(coordinate(*args, plan, execute=execute))
        final = first
        if kind:
            assert first['status'] == 'pending'
            key = first['items'][0]['notification_id']
            assert notify.status(key)['status'] == 'pending'
            assert observe(coordinate(*args, execute=execute)) == first
            with sqlite3.connect(queue) as db:
                row, = db.execute('SELECT id,category,title,body FROM notifications').fetchall()
            assert row[0] == key and row[1] == ('important_update' if kind == 'important_update' else 'needs_owner')
            decision = plan['decisions'][0]
            assert row[3].startswith(decision['body'])
            report['queued'] = row
            simulate_delivery(home, queue, key)
            assert notify.status(key)['status'] == 'delivered'
            final = observe(coordinate(*args, execute=execute))
            if kind == 'important_update':
                assert final['items'][0]['status'] == 'delivered'
            else:
                assert final['status'] == 'blocked_no_verifier'
                owner = SyntheticOwner()
                assert observe(coordinate(*args, fixture_verifier=owner, execute=execute))['status'] == 'waiting_reply'
                answer = 'June' if kind == 'clarification' else 'APPROVE ' + digest(decision)
                if kind == 'approval':
                    assert row[3].endswith(answer)
                owner.receipt = dict(notification_id=key, sender_id=77, is_bot=False, sender_chat=None,
                    origin_profile=profile, session=None, telegram_chat_id='-7', telegram_message_id=12,
                    receipt_id='fixture-'+key, answer=answer, decision_sha256=digest(decision))
                valid = owner.receipt
                owner.receipt = dict(valid, telegram_message_id=13)
                try:
                    coordinate(*args, fixture_verifier=owner, execute=execute)
                except ValueError as exc:
                    assert str(exc) == 'unverified receipt'
                    report['wrong_parent_rejected'] = str(exc)
                else:
                    raise AssertionError('accepted a reply to another message')
                owner.receipt = None
                assert observe(coordinate(*args, fixture_verifier=owner, execute=execute))['status'] == 'waiting_reply'
                owner.receipt = valid
                report['synthetic_receipt'] = owner.receipt
                final = observe(coordinate(*args, fixture_verifier=owner))
                if kind == 'approval':
                    assert final['status'] == 'approved'
                    final = observe(coordinate(*args, execute=execute))
                    assert final['items'][0]['status'] == 'completed'
                    assert final['items'][0]['result'] == {'note_id': 1}
                else:
                    assert final['items'][0]['status'] == 'answered' and final['items'][0]['answer'] == 'June'
        assert final['status'] == 'committed' and store.is_event_processed(event['id'])
        try:
            coordinate(*args, plan, execute=execute)
        except ValueError as exc:
            assert 'no resumable collected artifact' in str(exc)
            report['repeat_rejected'] = str(exc)
        else:
            raise AssertionError('accepted repeat')
        observe(final, after_rejection=True)
        assert all(store.get_checkpoint(w) == 60 for w in ('day', 'week'))
        with store._conn() as db:
            assert json.loads(db.execute('SELECT plan FROM coordinator_runs').fetchone()[0]) == plan
            assert db.execute('SELECT count(*) FROM coordinator_receipts').fetchone()[0] == int(
                kind in ('approval', 'clarification'))
        if kind:
            with sqlite3.connect(queue) as db:
                assert db.execute('SELECT id,status FROM notifications').fetchall() == [(key, 'delivered')]
        else:
            assert not Path(queue).exists()
    return report


if __name__ == '__main__':
    if not __debug__ or not Path('/.dockerenv').exists() or Path.cwd() != Path('/fixture/home/plugins/project'):
        raise SystemExit('isolated Docker only; assertions required')
    if sys.argv[1] == 'collect':
        (ROOT/'input').mkdir()
    reports = []
    for index, (name, text, kind) in enumerate(CASES, 1):
        root = ROOT/name
        if sys.argv[1] == 'collect':
            root.mkdir()
        config = SimpleNamespace(state_db=root/'state.db', artifacts_dir=root/'artifacts', max_json_size=0)
        store = CheckpointStore(config)
        if sys.argv[1] == 'collect':
            collect(root, store, text, index)
        else:
            reports.append(consume(root, store, config, kind))
            print(name, [s['result']['status'] for s in reports[-1]['states']], flush=True)
    if reports:
        (ROOT/'verified.json').write_text(json.dumps(reports, ensure_ascii=False, indent=2)+'\n')

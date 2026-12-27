import copy
import hashlib
import json
import multiprocessing
from types import SimpleNamespace

import pytest

from src.checkpoints import CheckpointStore
from src.event_notifications import enqueue_event
from test_offline_consumer_flow import flow
from test_resume_collected_cli import collected


def test_mixed_only_enqueues_new_question(flow):
    from src.agent_workflow import enqueue_questions
    from src.recovery import finalize_collected_artifact
    store, manager, analysis, adapter, path = flow
    analysis['questions'] = [{'finding_id': 'f', 'title': 'First', 'body': 'Choose'}]
    first = enqueue_questions(store, manager, analysis, adapter)
    finalize_collected_artifact(store, 'r', analysis['findings'], artifact_manager=manager, expected_sha256=analysis['artifact_sha256'])
    artifact = json.loads(path.read_text())
    artifact.update(run_id='r2', trigger_id='t2')
    artifact['windows'] = {'day': artifact['windows']['hour']}
    store.set_checkpoint('day', 60)
    store.create_run('r2', 't2', 120, artifact['windows'])
    path2 = path.parent / 'second.json'
    path2.write_text(json.dumps(artifact))
    sha = hashlib.sha256(path2.read_bytes()).hexdigest()
    store.update_run_status('r2', 'collected', result_path=str(path2), result_sha256=sha)
    new = copy.deepcopy(analysis)
    new.update(run_id='r2', artifact_sha256=sha)
    new['findings'][0].update(run_id='r2', finding_id='f2', window='day')
    new['questions'] = [{'finding_id': 'f2', 'title': 'First', 'body': 'Choose'},
                        {'finding_id': 'f2', 'title': 'Second', 'body': 'Choose'}]
    result = enqueue_questions(store, manager, new, adapter)
    assert result['status'] == 'mixed'
    assert result['results'][0]['previous_notification_id'] == first['id']
    assert result['results'][1]['inserted'] is True
    assert store.get_run('r2')['status'] == 'collected'


def test_identity_change_blocks_retry(flow):
    from src.agent_workflow import enqueue_questions
    store, manager, analysis, adapter, _ = flow
    analysis['questions'] = [{'finding_id': 'f', 'title': 'First', 'body': 'Choose'}]
    enqueue_questions(store, manager, analysis, adapter)
    class Changed:
        def correlation_identity(self):
            return ('different-profile', '/different-queue')
        def enqueue(self, payload):
            pytest.fail('identity changed')
    with pytest.raises(ValueError, match='identity'):
        enqueue_questions(store, manager, analysis, Changed())


EVENT = dict(id='gmail:fixture@example.test:msg-1', source='gmail', mailbox='fixture@example.test',
             references={'message_id': '1'}, occurred_at='1970-01-01T00:01:30Z',
             actor='a', title='example', content='payload')


def worker(db, start, done, output):
    store = CheckpointStore(SimpleNamespace(state_db=db))
    class Blocking:
        def correlation_identity(self):
            return ('profile', '/synthetic')
        def enqueue(self, payload):
            start.set()
            if not done.wait(10):
                raise RuntimeError('test timeout')
            return {'id': 'id1', 'inserted': True, 'status': 'pending'}
    try:
        enqueue_event(store, 'r', 'a'*64, EVENT, {'title': 'q', 'body': 'b'}, {}, Blocking())
        output.put('sent')
    except Exception as exc:
        output.put(type(exc).__name__ + ':' + str(exc))


def test_simultaneous_process_pending_fails_closed(tmp_path):
    db = tmp_path / 'state.db'
    store = CheckpointStore(SimpleNamespace(state_db=db))
    store.create_run('r', 't', 120, {})
    store.update_run_status('r', 'collected', result_path='/fixture', result_sha256='a'*64)
    start, done, output = multiprocessing.Event(), multiprocessing.Event(), multiprocessing.Queue()
    process = multiprocessing.Process(target=worker, args=(db, start, done, output))
    process.start()
    try:
        assert start.wait(10)
        class NoSend:
            def correlation_identity(self):
                return ('profile', '/synthetic')
            def enqueue(self, payload):
                pytest.fail('duplicate sent while pending')
        with pytest.raises(ValueError, match='uncertain'):
            enqueue_event(store, 'r', 'a'*64, EVENT, {'title': 'q', 'body': 'b'}, {}, NoSend())
    finally:
        done.set()
        process.join(10)
    assert process.exitcode == 0
    assert output.get(timeout=5) == 'sent'
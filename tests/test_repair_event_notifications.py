import hashlib
from unittest.mock import Mock

import pytest

from src.event_notifications import enqueue_event
from src.schema import Event
from test_resume_collected_cli import collected


@pytest.mark.parametrize('source', ['gmail', 'hermes_sessions'])
def test_event_model_and_json_share_one_queue_claim(collected, source):
    store, _, _, artifact = collected
    event = artifact['events'][0]
    if source == 'hermes_sessions':
        event = dict(event, source=source, mailbox=None, profile_id='worker', session_id='s',
                     message_id='1', id='hermes:worker:s:1', session_type='cron')
    adapter = Mock()
    adapter.correlation_identity.return_value = ('coordinator', '/queue')
    adapter.enqueue.return_value = dict(id='n', status='pending', inserted=True)
    question = dict(title='Question', body='Please decide')

    def send(run, value):
        return enqueue_event(store, run, store.get_run(run)['result_sha256'], value, question, {}, adapter)

    assert send('r', Event.model_validate(event))['inserted']
    with store._conn() as conn:
        row = conn.execute('SELECT * FROM event_notifications').fetchone()
        assert row['profile'] == 'coordinator'
        assert row['queue_hash'] == hashlib.sha256(b'/queue').hexdigest()
        assert row['status'] == 'sent'
    store.create_run('next', 'next-t', 180, {})
    store.update_run_status('next', 'collected', result_path='/fixture', result_sha256='b'*64)
    question['title'] = ' Question  '
    changed = dict(event, metadata={'status': 'updated', 'unread': True})
    assert send('next', changed)['status'] == 'duplicate'
    adapter.correlation_identity.return_value = ('coordinator', '/other')
    with pytest.raises(ValueError, match='identity'):
        send('next', changed)
    adapter.enqueue.assert_called_once()


@pytest.mark.parametrize('change', [dict(mailbox=None), dict(mailbox='me'), dict(id='gmail:1'),
                                    dict(references={'message_id': 'wrong'}), dict(version=2)])
def test_inconsistent_event_never_enqueues(collected, change):
    store, _, _, artifact = collected
    adapter = Mock()
    adapter.correlation_identity.return_value = ('p', '/queue')
    with pytest.raises(ValueError, match='identity|version'):
        enqueue_event(store, 'r', store.get_run('r')['result_sha256'],
                      Event.model_validate(dict(artifact['events'][0], **change)),
                      dict(title='q', body='b'), {}, adapter)
    adapter.enqueue.assert_not_called()

@pytest.mark.parametrize('damage', ['pending', 'missing', 'unverified', 'payload', 'queue'])
def test_retry_only_recovers_with_bound_insert_receipt(collected, damage):
    from test_synthetic_trigger import setup_flow
    from src.offline_consumer import run_offline

    store, manager, analysis, adapter, receipt = setup_flow(collected)
    with pytest.raises(ValueError, match='receipt'):
        run_offline(store, manager, analysis, adapter)
    with store._conn() as conn:
        if damage == 'missing':
            conn.execute('DELETE FROM notify_correlations')
        else:
            # Crash after durable verified_insert, before event claim completion.
            conn.execute("UPDATE event_notifications SET status='pending', notification_id=NULL")
            if damage == 'unverified':
                conn.execute('UPDATE notify_correlations SET verified_insert=0')
            elif damage == 'payload':
                conn.execute("UPDATE notify_correlations SET payload_sha256='foreign'")
            elif damage == 'queue':
                conn.execute("UPDATE notify_correlations SET queue_sha256='foreign'")
    if damage == 'pending':
        assert run_offline(store, manager, analysis, adapter, receipt)['status'] == 'committed'
        receipt.verified_receipt.assert_called_once()
    else:
        with pytest.raises(ValueError):
            run_offline(store, manager, analysis, adapter, receipt)
        receipt.verified_receipt.assert_not_called()
        assert store.get_run('r')['status'] == 'collected'
    adapter.enqueue.assert_called_once()


def test_changed_route_cannot_leave_a_verified_insert(collected):
    from test_synthetic_trigger import setup_flow
    from src.offline_consumer import run_offline

    store, manager, analysis, adapter, receipt = setup_flow(collected)
    adapter.correlation_identity.side_effect = [('p', '/one'), ('p', '/two')]
    with pytest.raises(ValueError, match='identity'):
        run_offline(store, manager, analysis, adapter, receipt)
    with store._conn() as conn:
        row = conn.execute('SELECT status, verified_insert FROM notify_correlations').fetchone()
        assert tuple(row) == ('uncertain', None)
    receipt.verified_receipt.assert_not_called()

def test_legacy_processed_digest_requires_exact_match(tmp_path):
    from types import SimpleNamespace
    from src.checkpoints import CheckpointStore
    from src.recovery import finalize_collected_artifact
    from src.event_notifications import digest
    from test_overlapping_windows import prepare
    from test_event_notification_safety import EVENT

    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    event = dict(EVENT, metadata={'unread': True})
    for window in ('hour', 'day'):
        store.set_checkpoint(window, 60)
    first = prepare(store, tmp_path, 'one', 'hour', 60, 120, event)
    finalize_collected_artifact(store, 'one', [first])
    with store._conn() as conn:
        conn.execute('UPDATE processed_event_identity SET sha256=?', (digest(event),))
    second = prepare(store, tmp_path, 'two', 'day', 60, 180, event)
    finalize_collected_artifact(store, 'two', [second])
    assert store.get_checkpoint('day') == 180


def test_invalid_second_question_does_not_send_first(collected):
    import json
    from src.agent_workflow import enqueue_questions
    from test_synthetic_trigger import setup_flow

    store, manager, analysis, adapter, _ = setup_flow(collected)
    _, _, path, artifact = collected
    event = dict(artifact['events'][0], id='gmail:fixture@example.test:msg-2')  # mismatched ref
    artifact['events'].append(event)
    artifact['windows']['hour']['event_ids'].append(event['id'])
    artifact['sources'][0]['event_count'] = 2
    path.write_text(json.dumps(artifact))
    analysis['artifact_sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
    with store._conn() as conn:
        conn.execute('UPDATE runs SET result_sha256=?', (analysis['artifact_sha256'],))
    analysis['findings'].append(dict(analysis['findings'][0], finding_id='g',
                                     dedup_key='g', source_event_id=event['id']))
    analysis['questions'] = [dict(finding_id=f, title='Title', body='Choose') for f in ('f', 'g')]
    with pytest.raises(ValueError, match='identity'):
        enqueue_questions(store, manager, analysis, adapter)
    adapter.enqueue.assert_not_called()

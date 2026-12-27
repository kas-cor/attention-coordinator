import copy
import hashlib
import json

import pytest

from src.offline_consumer import run_offline
from test_offline_consumer_flow import flow, FixtureReceipt
from test_resume_collected_cli import collected


@pytest.mark.parametrize('workflow', ['offline', 'agent'])
@pytest.mark.parametrize('window', ['day', 'week'])
def test_same_event_next_window_does_not_enqueue_again(flow, window, workflow):
    from src.agent_workflow import enqueue_questions
    from src.recovery import finalize_collected_artifact

    store, manager, analysis, adapter, path = flow
    if workflow == 'agent':
        analysis['questions'] = [{'title': 'Question', 'body': 'Please decide', 'finding_id': 'f'}]
        first = enqueue_questions(store, manager, analysis, adapter)
        finalize_collected_artifact(store, 'r', analysis['findings'], artifact_manager=manager,
                                    expected_sha256=analysis['artifact_sha256'])
    else:
        first = run_offline(store, manager, analysis, adapter, FixtureReceipt())
    artifact = json.loads(path.read_text())
    artifact['events'][0]['metadata'] = {'unread': False}
    artifact['run_id'] = 'r2'
    artifact['trigger_id'] = 't2'
    artifact['windows'] = {window: artifact['windows']['hour']}
    store.set_checkpoint(window, 60)
    store.create_run('r2', 't2', 120, artifact['windows'])
    second_path = path.parent / 'second.json'
    second_path.write_text(json.dumps(artifact))
    digest = hashlib.sha256(second_path.read_bytes()).hexdigest()
    store.update_run_status('r2', 'collected', result_path=str(second_path), result_sha256=digest)
    second_analysis = copy.deepcopy(analysis)
    second_analysis.update(run_id='r2', artifact_sha256=digest)
    second_analysis['findings'][0].update(run_id='r2', finding_id='f2', window=window)
    class Receipt:
        def verified_receipt(self, expected):
            pytest.fail('a prior notification must not authorize the new run')
    if workflow == 'agent':
        second_analysis['questions'][0]['finding_id'] = 'f2'
        second = enqueue_questions(store, manager, second_analysis, adapter)
    else:
        second = run_offline(store, manager, second_analysis, adapter, Receipt())
    assert second['status'] == 'duplicate'
    assert second['new_authorization'] is False
    assert second.get('previous_notification_id') == first['id' if workflow == 'agent' else 'notification_id']
    assert store.get_run('r2')['status'] == 'collected'
    with store._conn() as conn:
        exists = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='synthetic_actions'").fetchone()
        if exists:
            assert conn.execute("SELECT COUNT(*) FROM synthetic_actions WHERE run_id='r2'").fetchone()[0] == 0
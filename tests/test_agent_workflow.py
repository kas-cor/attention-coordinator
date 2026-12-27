import copy
import json
import os
import subprocess
import sys
import sqlite3
import pytest

from test_offline_consumer_flow import flow
from test_resume_collected_cli import collected


def test_agent_enqueue_replay_and_tampering(flow):
    from src.agent_workflow import enqueue_questions
    store, manager, analysis, adapter, path = flow
    analysis.pop('confirmed')
    analysis['questions'] = [{'finding_id': 'f', 'title': 'Decision needed', 'body': 'Which option?'}]
    first = enqueue_questions(store, manager, analysis, adapter)
    second = enqueue_questions(store, manager, analysis, adapter)
    assert first['id'] == second['id']
    assert second['inserted'] is False
    assert adapter.status(first['id'])['status'] == 'pending'
    assert store.get_checkpoint('hour') == 60
    changed = copy.deepcopy(analysis)
    changed['questions'][0]['body'] = 'Changed?'
    with pytest.raises(ValueError):
        enqueue_questions(store, manager, changed, adapter)
    path.write_text('tampered')
    with pytest.raises(ValueError):
        enqueue_questions(store, manager, analysis, adapter)
    with sqlite3.connect(adapter.home + '/data/unified-notify.sqlite3') as conn:
        assert conn.execute('select count(*) from notifications').fetchone()[0] == 1


def test_agent_rejects_forged_source(flow):
    from src.agent_workflow import enqueue_questions
    store, manager, analysis, adapter, _ = flow
    analysis['questions'] = [{'finding_id': 'f', 'title': 'Question', 'body': 'Choose?'}]
    analysis['findings'][0]['source'] = 'forged'
    with pytest.raises(ValueError):
        enqueue_questions(store, manager, analysis, adapter)


def test_agent_uncertain_outcome_blocks_retry(flow):
    from src.agent_workflow import enqueue_questions
    store, manager, analysis, adapter, _ = flow
    analysis['questions'] = [{'finding_id': 'f', 'title': 'Question', 'body': 'Choose?'}]
    class Uncertain:
        def correlation_identity(self):
            return adapter.correlation_identity()

        def enqueue(self, payload):
            raise OSError('unknown outcome')
    with pytest.raises(OSError):
        enqueue_questions(store, manager, analysis, Uncertain())
    with pytest.raises(ValueError, match='uncertain'):
        enqueue_questions(store, manager, analysis, adapter)


def test_agent_cli_real_queue_no_receipt(flow, tmp_path):
    from test_resume_collected_cli import ROOT
    store, manager, analysis, adapter, path = flow
    analysis.pop('confirmed')
    analysis['questions'] = [{'finding_id': 'f', 'title': 'Question', 'body': 'Choose?'}]
    file = tmp_path / 'analysis.json'
    file.write_text(json.dumps(analysis))
    import shutil
    shutil.copytree(os.path.dirname(os.environ['TEST_UNIFIED_NOTIFY_CLI']), tmp_path / 'notify',
                    ignore=shutil.ignore_patterns('__pycache__', '.git', '.pytest_cache'))
    command = [sys.executable, str(ROOT / 'tests/fixture_questions_cli.py'), str(tmp_path)]
    env = dict(os.environ, HERMES_HOME=adapter.home, PYTHONPATH=os.pathsep.join([os.environ['PYTHONPATH'], str(ROOT)]))
    first = subprocess.run(command, env=env, capture_output=True, text=True)
    assert first.returncode == 0, first.stderr
    replay = subprocess.run(command, env=env, capture_output=True, text=True)
    assert replay.returncode == 0, replay.stderr
    assert json.loads(first.stdout)['id'] == json.loads(replay.stdout)['id']
    analysis['questions'][0]['body'] = 'tampered'
    file.write_text(json.dumps(analysis))
    assert subprocess.run(command, env=env, capture_output=True, text=True).returncode != 0
    assert store.get_checkpoint('hour') == 60

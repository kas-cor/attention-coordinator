import pytest

from src.agent_workflow import enqueue_questions
from test_offline_consumer_flow import flow
from test_resume_collected_cli import collected


@pytest.mark.parametrize('finding_id', [None, 'unknown'])
def test_question_requires_existing_finding(flow, finding_id):
    store, manager, analysis, adapter, _ = flow
    question = {'title': 'Decision', 'body': 'Which option?'}
    if finding_id is not None:
        question['finding_id'] = finding_id
    analysis['questions'] = [question]
    with pytest.raises(ValueError):
        enqueue_questions(store, manager, analysis, adapter)
    from pathlib import Path
    assert not Path(adapter.home, 'data', 'unified-notify.sqlite3').exists()


def test_question_rejects_duplicate_finding_identity(flow):
    store, manager, analysis, adapter, _ = flow
    analysis['questions'] = [{'finding_id': 'f', 'title': 'Decision', 'body': 'Choose'}]
    analysis['findings'].append(dict(analysis['findings'][0]))
    with pytest.raises(ValueError):
        enqueue_questions(store, manager, analysis, adapter)

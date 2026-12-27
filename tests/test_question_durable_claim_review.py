import pytest
from test_offline_consumer_flow import flow
from test_resume_collected_cli import collected
from src.agent_workflow import enqueue_questions


def test_preflight_race_remains_blocked_after_state_restoration(flow):
    store, manager, analysis, adapter, _ = flow
    analysis['questions'] = [{'finding_id': 'f', 'title': 'Question', 'body': 'Choose'}]
    class Racing:
        def correlation_identity(self): return adapter.correlation_identity()
        def enqueue(self, payload):
            store.set_checkpoint('hour', 61)
            return adapter.enqueue(payload)
    with pytest.raises(ValueError, match='reconciliation'):
        enqueue_questions(store, manager, analysis, Racing())
    store.set_checkpoint('hour', 60)
    with pytest.raises(ValueError, match='reconciliation'):
        enqueue_questions(store, manager, analysis, Racing())

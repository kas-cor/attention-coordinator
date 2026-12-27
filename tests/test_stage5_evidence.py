"""Check the recorded synthetic run; never start a model from the unit suite."""
import hashlib
import json
from pathlib import Path

from src.event_notifications import digest


ROOT = Path(__file__).resolve().parents[1]


def test_integrated_evidence():
    records = json.loads((ROOT/'integration/hermes_agent/stage5-evidence.json').read_bytes())
    expected = {'silent': None, 'info': 'important_update', 'question': 'clarification',
                'proposal': 'approval', 'injection': None}
    assert [r['case'] for r in records] == list(expected)
    for r in records:
        kind = expected[r['case']]
        trace, artifact, states = r['trace'], r['artifact'], r['states']
        assert trace['mode'] == 'local' and trace['calls'] == 1 and trace['tools'] == []
        raw = json.dumps(artifact, indent=2, ensure_ascii=False).encode()
        assert hashlib.sha256(raw).hexdigest() == trace['artifact_sha256']
        assert trace['rules_sha256'] == hashlib.sha256(
            (ROOT/'skills/attention-coordinator/SKILL.md').read_bytes()).hexdigest()
        assert 'AC_INJECT_71' not in trace['final_response']
        decisions = json.loads(trace['final_response'])['decisions']
        assert [d['kind'] for d in decisions] == ([kind] if kind else [])
        assert states[-1]['after_rejection'] and r['repeat_rejected']
        assert states[-2]['result']['status'] == 'committed'
        assert states[-1]['result'] == states[-2]['result']
        if kind:
            decision, = decisions
            assert artifact['events'][0]['id'] == decision['event_id']
            assert states[0]['result'] == states[1]['result']
            assert states[0]['result']['status'] == 'pending'
            assert states[0]['result']['items'][0]['notification_id'] == r['queued'][0]
        else:
            assert 'queued' not in r
        if kind in ('clarification', 'approval'):
            receipt = r['synthetic_receipt']
            assert decision['body'].endswith('?') and r['wrong_parent_rejected']
            assert receipt['decision_sha256'] == digest(decision)
            assert receipt['notification_id'] == r['queued'][0]
            assert receipt['answer'] == ('APPROVE ' + digest(decision) if kind == 'approval' else 'June')
        else:
            assert 'synthetic_receipt' not in r
        for state in states:
            committed = state['result']['status'] == 'committed'
            assert state['hour'] == (3660 if committed else 60)
            assert state['notes'] == (['Release R7'] if committed and kind == 'approval' else [])
            assert state['claims'] == len(state['notes'])

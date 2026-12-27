import json
import pytest
from src.event_notifications import enqueue_event
from src.notify_correlation import enqueue_once
from src.recovery import claim_recovery, plan_recovery_batch, apply_recovery_batch
from test_offline_consumer_flow import flow
from test_resume_collected_cli import collected

@pytest.mark.parametrize('fn', [enqueue_event, enqueue_once])
def test_unknown_enqueue_status_is_uncertain(flow, fn):
    store, _, analysis, _, path = flow
    class Adapter:
        def correlation_identity(self): return ('profile', '/queue')
        def enqueue(self, payload): return {'id': 'n', 'inserted': True, 'status': 'mystery'}
    args = (store, 'r', analysis['artifact_sha256'])
    if fn is enqueue_event:
        args += (json.loads(path.read_text())['events'][0], {'title': 'q', 'body': 'b'}, {})
    else:
        args += ({},)
    with pytest.raises(ValueError, match='uncertain'):
        fn(*args, Adapter())
    with pytest.raises(ValueError, match='uncertain'):
        fn(*args, Adapter())

@pytest.mark.parametrize('mode', ['claim', 'plan', 'apply'])
def test_unknown_run_status_blocks_recovery(collected, mode):
    store, _, _, _ = collected
    with store._conn() as conn:
        conn.execute("UPDATE runs SET status='mystery' WHERE run_id='r'")
    db = store.config.state_db
    batch = [{'trigger_id': 'other', 'cutoff_at': 120}]
    if mode == 'claim':
        result = claim_recovery(db, 't', 120)
    elif mode == 'plan':
        result = plan_recovery_batch(db, batch)
    else:
        import hashlib, json
        payload = json.dumps({'triggers': [('other', 120)], 'cutoff_at': 120}, separators=(',', ':'))
        run_id = 'recovery-batch-' + hashlib.sha256(payload.encode()).hexdigest()[:20]
        result = apply_recovery_batch(db, batch, expected_run_id=run_id)
    assert result['action'].startswith('blocked')
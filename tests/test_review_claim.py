from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from types import SimpleNamespace

import pytest
from src.checkpoints import CheckpointStore, RunAlreadyClaimed
from src.recovery import apply_recovery_batch, claim_recovery, plan_recovery_batch


def test_collection_claim_is_exclusive_and_checks_checkpoints(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    checkpoints = {'hour': 60, 'day': 60, 'week': 60}
    for key, value in checkpoints.items():
        store.set_checkpoint(key, value)
    gate = Barrier(2)
    def claim(n):
        gate.wait()
        try:
            return store.create_run(f'r{n}', 't', 120, {}, checkpoints=checkpoints)
        except RunAlreadyClaimed:
            return 'blocked'
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(claim, range(2)))
    assert results.count('blocked') == 1
    winner = next(x for x in results if x != 'blocked')
    assert store.get_run(winner)['status'] == 'collecting'


def test_stale_checkpoints_do_not_claim(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    for key in ('hour', 'day', 'week'):
        store.set_checkpoint(key, 60)
    with pytest.raises(ValueError, match='checkpoint'):
        store.create_run('r', 't', 120, {}, checkpoints={'hour': 59, 'day': 60, 'week': 60})
    assert store.get_run('r') is None


def test_coalesced_trigger_cannot_claim_collection(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    checkpoints = dict.fromkeys(('hour', 'day', 'week'), 60)
    for key, value in checkpoints.items():
        store.set_checkpoint(key, value)
    batch = [{'trigger_id': 'old', 'cutoff_at': 110}, {'trigger_id': 'new', 'cutoff_at': 120}]
    plan = plan_recovery_batch(store.db_path, batch)
    assert apply_recovery_batch(store.db_path, batch, expected_run_id=plan['run_id'])['action'] == 'applied'
    assert claim_recovery(store.db_path, 'old', 110)['action'] == 'blocked_coalesced'
    with pytest.raises(RunAlreadyClaimed):
        store.create_run('another', 'old', 110, {}, checkpoints=checkpoints)


def test_recovery_dry_run_does_not_create_missing_db(tmp_path):
    path = tmp_path / 'absent.db'
    with pytest.raises(Exception):
        claim_recovery(path, 't', 120, dry_run=True)
    assert list(tmp_path.iterdir()) == []

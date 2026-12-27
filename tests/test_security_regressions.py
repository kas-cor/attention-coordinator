from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from src.checkpoints import CheckpointStore
from src.recovery import apply_recovery_batch, claim_recovery, plan_recovery_batch


def test_single_claim_cannot_rewrite_coalesced_trigger(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    batch = [{'trigger_id': 'old', 'cutoff_at': 100}, {'trigger_id': 'new', 'cutoff_at': 120}]
    plan = plan_recovery_batch(store.db_path, batch)
    applied = apply_recovery_batch(store.db_path, batch, expected_run_id=plan['run_id'])
    assert applied['action'] == 'applied'
    with store._conn() as conn:
        before = tuple(conn.execute("SELECT run_id,status,cutoff_at FROM triggers WHERE trigger_id='old'").fetchone())
    result = claim_recovery(store.db_path, 'old', 120)
    with store._conn() as conn:
        after = tuple(conn.execute("SELECT run_id,status,cutoff_at FROM triggers WHERE trigger_id='old'").fetchone())
    assert result['action'] == 'blocked_coalesced'
    assert after == before


def test_collecting_claim_has_exactly_one_winner(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.create_run('r', 't', 120, {})
    def claim(_):
        try:
            store.update_run_status('r', 'collecting')
            return 'claimed'
        except ValueError:
            return 'blocked'
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(claim, range(2))) == ['blocked', 'claimed']
    with pytest.raises(ValueError):
        store.update_run_status('r', 'collecting')


@pytest.mark.parametrize('existing', [False, True])
def test_dry_run_does_not_create_or_migrate_database(tmp_path, monkeypatch, existing):
    import collect
    db = tmp_path / 'db' / 'state.db'
    if existing:
        db.parent.mkdir()
        db.write_bytes(b'not a sqlite database')
    args = SimpleNamespace(cutoff_at=120, checkpoints_json='{"hour":60,"day":60,"week":60}',
        activate_collection=True, max_catchup_seconds=1000, state_db=db,
        artifacts_dir=str(tmp_path / 'artifacts'), bootstrap_policy='lookback', profiles_root=None,
        exclude_profiles='[]', run_id='r', dry_run=True)
    monkeypatch.setattr(collect, 'parse_args', lambda: args)
    monkeypatch.setattr(collect, 'load_profile_runtime_config', lambda: {
        'collection_activation': 'enabled', 'max_catchup_seconds': 1000,
        'state_db': db, 'artifacts_dir': tmp_path / 'artifacts'})
    monkeypatch.setattr(collect, 'CollectorConfig', lambda **kw: SimpleNamespace(**kw))
    assert collect.main() == 0
    if existing:
        assert db.read_bytes() == b'not a sqlite database'
    else:
        assert not db.parent.exists()

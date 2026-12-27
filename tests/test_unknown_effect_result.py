import pytest
from types import SimpleNamespace
from src.checkpoints import CheckpointStore
from src.recovery import execute_effect_once, finalize_collected_artifact
from test_overlapping_windows import EVENT, prepare


def test_unknown_return_remains_uncertain_and_blocks_retry(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.set_checkpoint('hour', 60)
    finding = prepare(store, tmp_path, 'r', 'hour', 60, 120, EVENT)
    finalize_collected_artifact(store, 'r', [finding])
    calls = []
    def unknown():
        calls.append(1)
        return None
    with pytest.raises(ValueError, match='uncertain'):
        execute_effect_once(store, 'r', finding['finding_id'], 'notification', unknown)
    with pytest.raises(ValueError, match='effect'):
        execute_effect_once(store, 'r', finding['finding_id'], 'notification', unknown)
    assert calls == [1]
    with store._conn() as conn:
        assert conn.execute("select status from recovery_effects where finding_id=?", (finding['finding_id'],)).fetchone()[0] == 'uncertain'

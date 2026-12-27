"""A stored collection must never be silently collected again."""
from types import SimpleNamespace

import pytest

from src.checkpoints import CheckpointStore


def test_collected_trigger_refuses_recollection(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.create_run('r', 't', 123, {'hour': {'status': 'ready'}})
    store.update_run_status('r', 'collected', result_path='/synthetic/result.json', result_sha256='0' * 64)
    with pytest.raises(RuntimeError, match='collected'):
        store.create_run('another', 't', 123, {'hour': {'status': 'ready'}})
    assert store.get_run('r')['status'] == 'collected'

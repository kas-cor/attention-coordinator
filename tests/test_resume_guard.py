import json
from types import SimpleNamespace

import pytest

from src.checkpoints import CheckpointStore


def test_resume_does_not_replace_original_windows(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    store.create_run('first', 'trigger', 100, {'hour': {'from': 10}})
    with pytest.raises(ValueError, match='windows'):
        store.create_run('second', 'trigger', 100, {'hour': {'from': 20}})
    assert json.loads(store.get_run('first')['windows_json']) == {'hour': {'from': 10}}

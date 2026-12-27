from types import SimpleNamespace

import pytest

from src.artifacts import ArtifactManager
from src.schema import CollectorOutput


def test_small_result_is_durable_and_reloads(tmp_path):
    manager = ArtifactManager(SimpleNamespace(artifacts_dir=tmp_path, max_json_size=999999))
    result = CollectorOutput(run_id='run', coordinator_profile_id='test', started_at='2020-01-01T00:00:00Z',
                             cutoff_at='2020-01-01T00:00:00Z', windows={}, events=[], sources=[])
    inline, path = manager.maybe_store_artifact(result)
    assert path is not None
    assert manager.load_artifact(path) == result
    assert inline == result
    assert manager.list_artifacts('run') == [tmp_path / __import__('pathlib').Path(path).name]


def test_atomic_write_failure_preserves_existing_file(tmp_path, monkeypatch):
    import src.artifacts as artifacts
    path = tmp_path / 'result.json'
    path.write_text('old')
    def fail(*args):
        raise OSError('injected replace failure')
    monkeypatch.setattr(artifacts.os, 'replace', fail)
    with pytest.raises(OSError, match='injected'):
        artifacts.atomic_write_text(path, 'new')
    assert path.read_text() == 'old'
    assert sorted(p.name for p in tmp_path.iterdir()) == ['result.json']

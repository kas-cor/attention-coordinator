from types import SimpleNamespace

from src.checkpoints import CheckpointStore


def test_collected_result_path_is_saved_and_survives_status_changes(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / "state.db"))
    store.create_run("run", "trigger", 100, {})
    store.update_run_status("run", "collected", result_path="result.json", result_sha256="0" * 64)
    assert store.get_run("run")["result_path"] == "result.json"
    store.update_run_status("run", "completed")
    assert store.get_run("run")["result_path"] == "result.json"

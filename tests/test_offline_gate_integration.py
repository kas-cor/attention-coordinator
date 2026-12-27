import json
import sys

import collect
import src.config as config_module


def test_gate_rejects_hold_before_store_or_sources(tmp_path, monkeypatch, capsys):
    plugin = tmp_path / 'plugin'
    plugin.mkdir()
    config_file = plugin / 'config.yaml'
    config_file.write_text(
        f'state_db: {plugin / "state.db"}\nartifacts_dir: {plugin / "artifacts"}\n'
        f'collector_script: {plugin / "collect.py"}\ncollection_activation: hold\n'
        'max_catchup_seconds: 1000\n'
    )
    monkeypatch.setattr(config_module, 'PROFILE_CONFIG_PATH', config_file)
    monkeypatch.setattr(config_module, 'PLUGIN_DIR', plugin)
    monkeypatch.setattr(config_module, 'EXPECTED_STATE_DB', plugin / 'state.db')
    monkeypatch.setattr(config_module, 'EXPECTED_ARTIFACTS_DIR', plugin / 'artifacts')
    monkeypatch.setattr(config_module, 'EXPECTED_PROFILES_ROOT', tmp_path)
    def forbidden(*args, **kwargs):
        raise AssertionError('DB or source accessed before gate')
    monkeypatch.setattr(collect, 'CheckpointStore', forbidden)
    monkeypatch.setattr(collect, 'GmailAdapter', forbidden)
    monkeypatch.setattr(collect, 'SessionsAdapter', forbidden)
    monkeypatch.setattr(sys, 'argv', ['collect.py', '--cutoff-at', '1000', '--checkpoints-json',
                                    json.dumps({'hour': 900, 'day': 900, 'week': 900}),
                                    '--activate-collection', '--max-catchup-seconds', '1000'])
    assert collect.main() != 0
    assert 'hold' in capsys.readouterr().err
    assert not (plugin / 'state.db').exists()
    assert not (plugin / 'artifacts').exists()

import hashlib
import json
import os
import subprocess
import sys

import pytest

from test_resume_collected_cli import collected, snapshot, ROOT


def run_cli(tmp_path, directory, analysis):
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([str(tmp_path), str(ROOT)]))
    return subprocess.run([sys.executable, str(ROOT / 'resume_collected.py'), '--state-db', str(tmp_path / 'state.db'), '--artifacts-dir', str(directory), '--run-id', 'r', '--analysis', str(analysis)], capture_output=True, text=True, env=env)


def test_offline_cli_commits_only_confirmed_digest_bound_analysis(tmp_path, collected):
    store, directory, path, artifact = collected
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    finding = {'finding_id': 'f', 'run_id': 'r', 'dedup_key': 'd', 'window': 'hour', 'source': 'gmail', 'source_event_id': 'gmail:fixture@example.test:msg-1'}
    analysis = tmp_path / 'analysis.json'
    data = {'run_id': 'r', 'artifact_sha256': digest, 'confirmed': True, 'findings': [finding]}
    analysis.write_text(json.dumps(data))
    before = snapshot(tmp_path / 'state.db')
    data['confirmed'] = False
    analysis.write_text(json.dumps(data))
    assert run_cli(tmp_path, directory, analysis).returncode != 0
    assert snapshot(tmp_path / 'state.db') == before
    data['confirmed'] = True
    data['artifact_sha256'] = '0' * 64
    analysis.write_text(json.dumps(data))
    assert run_cli(tmp_path, directory, analysis).returncode != 0
    assert snapshot(tmp_path / 'state.db') == before
    data['artifact_sha256'] = digest
    analysis.write_text(json.dumps(data))
    result = run_cli(tmp_path, directory, analysis)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)['status'] == 'committed'
    assert store.get_checkpoint('hour') == 120
    assert store.get_finding('f')['run_id'] == 'r'
    assert store.is_event_processed('gmail:fixture@example.test:msg-1')
    with store._conn() as conn:
        assert conn.execute("select status from triggers where trigger_id='t'").fetchone()[0] == 'processed'
        assert conn.execute('select count(*) from notifications').fetchone()[0] == 0
        assert conn.execute('select count(*) from delegated_tasks').fetchone()[0] == 0
    after = snapshot(tmp_path / 'state.db')
    assert run_cli(tmp_path, directory, analysis).returncode != 0
    assert snapshot(tmp_path / 'state.db') == after


@pytest.mark.parametrize('case', ['modified', 'symlink', 'checkpoint'])
def test_execution_rejects_changed_artifact_or_checkpoint(tmp_path, collected, case):
    store, directory, path, artifact = collected
    analysis = tmp_path / 'analysis.json'
    analysis.write_text(json.dumps({'run_id': 'r', 'artifact_sha256': hashlib.sha256(path.read_bytes()).hexdigest(), 'confirmed': True, 'findings': [{'finding_id': 'f', 'run_id': 'r', 'dedup_key': 'd', 'window': 'hour', 'source': 'gmail', 'source_event_id': 'gmail:fixture@example.test:msg-1'}]}))
    if case == 'modified':
        artifact['events'][0]['content'] = 'tampered'
        path.write_text(json.dumps(artifact))
    elif case == 'symlink':
        original = tmp_path / 'outside.json'
        original.write_bytes(path.read_bytes())
        path.unlink()
        path.symlink_to(original)
    else:
        store.set_checkpoint('hour', 61)
    before = snapshot(tmp_path / 'state.db')
    assert run_cli(tmp_path, directory, analysis).returncode != 0
    assert snapshot(tmp_path / 'state.db') == before
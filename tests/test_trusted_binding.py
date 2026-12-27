import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

import pytest

from test_resume_collected_cli import collected, invoke, snapshot
from test_offline_resume_execution import run_cli


def test_replaced_artifact_and_recomputed_analysis_digest_are_not_trusted(tmp_path, collected):
    store, directory, path, artifact = collected
    artifact['events'][0]['content'] = 'replacement'
    path.write_text(json.dumps(artifact))
    before = snapshot(tmp_path / 'state.db')
    result = invoke(tmp_path, directory)
    assert result.returncode != 0
    analysis = tmp_path / 'analysis.json'
    analysis.write_text(json.dumps({'run_id': 'r', 'artifact_sha256': hashlib.sha256(path.read_bytes()).hexdigest(), 'confirmed': True, 'findings': [{'finding_id': 'f', 'run_id': 'r', 'dedup_key': 'd', 'window': 'hour', 'source': 'gmail', 'source_event_id': 'gmail:fixture@example.test:msg-1'}]}))
    assert run_cli(tmp_path, directory, analysis).returncode != 0
    assert snapshot(tmp_path / 'state.db') == before


@pytest.mark.parametrize('digest', [None, '', 'x' * 64])
def test_missing_or_invalid_database_digest_fails_closed(tmp_path, collected, digest):
    store, directory, path, artifact = collected
    with store._conn() as conn:
        conn.execute("UPDATE runs SET result_sha256=? WHERE run_id='r'", (digest,))
    analysis = tmp_path / 'analysis.json'
    analysis.write_text(json.dumps({'run_id': 'r', 'artifact_sha256': hashlib.sha256(path.read_bytes()).hexdigest(), 'confirmed': True, 'findings': []}))
    before = snapshot(tmp_path / 'state.db')
    assert invoke(tmp_path, directory).returncode != 0
    assert run_cli(tmp_path, directory, analysis).returncode != 0
    assert snapshot(tmp_path / 'state.db') == before


def test_concurrent_finalization_only_one_commits(tmp_path, collected):
    store, directory, path, artifact = collected
    analysis = tmp_path / 'analysis.json'
    analysis.write_text(json.dumps({'run_id': 'r', 'artifact_sha256': hashlib.sha256(path.read_bytes()).hexdigest(), 'confirmed': True, 'findings': [{'finding_id': 'f', 'run_id': 'r', 'dedup_key': 'd', 'window': 'hour', 'source': 'gmail', 'source_event_id': 'gmail:fixture@example.test:msg-1'}]}))
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: run_cli(tmp_path, directory, analysis), range(2)))
    assert sorted(r.returncode for r in results) == [0, 1]
    assert store.get_checkpoint('hour') == 120


def test_additive_migration_preserves_old_rows_and_never_infers_digest(tmp_path, collected):
    from src.checkpoints import CheckpointStore
    from types import SimpleNamespace
    store, directory, path, artifact = collected
    db = tmp_path / 'state.db'
    with sqlite3.connect(db) as conn:
        conn.execute('ALTER TABLE runs DROP COLUMN result_sha256')
    before = snapshot(db)
    assert invoke(tmp_path, directory).returncode != 0
    CheckpointStore(SimpleNamespace(state_db=db))
    CheckpointStore(SimpleNamespace(state_db=db))
    after = snapshot(db)
    for table in before:
        if table != 'runs':
            assert after[table] == before[table]
    with sqlite3.connect(db) as conn:
        columns = [row[1] for row in conn.execute('PRAGMA table_info(runs)')]
        old_columns = [col for col in columns if col != 'result_sha256']
        assert conn.execute('SELECT ' + ','.join(old_columns) + ' FROM runs').fetchall() == before['runs']
        assert conn.execute('SELECT result_sha256 FROM runs').fetchone()[0] is None
    assert invoke(tmp_path, directory).returncode != 0


def test_real_collect_cli_binds_bytes_and_ignores_orphan(tmp_path):
    from test_resume_collected_cli import ROOT
    from src.checkpoints import CheckpointStore
    from types import SimpleNamespace
    # Child processes have synthetic paths and adapters; network and subprocesses are forbidden.
    (tmp_path / 'sitecustomize.py').write_text('''\
import os, socket, subprocess
from pathlib import Path
root = Path(os.environ['SYNTHETIC_ROOT'])
import src.config as c
c.EXPECTED_STATE_DB = root / 'state.db'
c.EXPECTED_ARTIFACTS_DIR = root / 'artifacts'
c.EXPECTED_PROFILES_ROOT = root / 'profiles'
def config():
    return {'state_db': c.EXPECTED_STATE_DB, 'artifacts_dir': c.EXPECTED_ARTIFACTS_DIR, 'collection_activation': 'enabled', 'max_catchup_seconds': 1000}
c.load_profile_runtime_config = config
def blocked(*a, **k): raise AssertionError('external access forbidden')
socket.socket.connect = blocked
socket.socket.connect_ex = blocked
subprocess.Popen = blocked
from src.gmail_adapter import GmailAdapter
from src.sessions_adapter import SessionsAdapter
def fake(self, *args):
    if os.environ.get('FORBID_SOURCES'):
        raise AssertionError('sources must not be read')
    return [], {'source': 'synthetic', 'status': 'ok', 'complete': True, 'event_count': 0}
GmailAdapter.collect = fake
SessionsAdapter.collect = fake
# test: inject failure before DB binding to verify result_path/sha256 not set
if os.environ.get('INJECT_FAILURE'):
    from src.checkpoints import CheckpointStore
    original = CheckpointStore.update_run_status
    def fail_before_db(self, run_id, status, *args, **kwargs):
        if status == 'collected':
            raise RuntimeError('injected before DB binding')
    CheckpointStore.update_run_status = fail_before_db
''')
    env = dict(os.environ, SYNTHETIC_ROOT=str(tmp_path), PYTHONPATH=os.pathsep.join([str(tmp_path), str(ROOT)]))
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    for window in ('hour', 'day', 'week'):
        store.set_checkpoint(window, 60)
    orphan_dir = tmp_path / 'artifacts'
    orphan_dir.mkdir()
    orphan = orphan_dir / 'orphan.json'
    orphan.write_text('untrusted')
    cmd = [sys.executable, str(ROOT / 'collect.py'), '--cutoff-at', '120', '--checkpoints-json', '{"hour":60,"day":60,"week":60}', '--trigger-id', 't', '--run-id', 'r', '--profiles-root', str(tmp_path / 'profiles'), '--activate-collection', '--max-catchup-seconds', '1000']
    failed = subprocess.run(cmd, env={**env, 'INJECT_FAILURE': '1'}, capture_output=True, text=True)
    assert failed.returncode != 0
    interrupted = store.get_run('r')
    # An interrupted claim is never taken over automatically.
    assert interrupted['status'] == 'collecting'
    assert interrupted['result_path'] is None and interrupted['result_sha256'] is None
    orphaned = set(orphan_dir.glob('run-*.json'))
    assert len(orphaned) == 1
    result = subprocess.run(cmd, env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)['status'] == 'coalesced'
    assert store.get_run('r')['result_path'] is None
    cmd[cmd.index('t')] = 't2'
    cmd[cmd.index('r')] = 'r2'
    result = subprocess.run(cmd, env={**env, 'FORBID_SOURCES': '1'}, capture_output=True, text=True)
    assert result.returncode != 0
    assert 'active run r blocks collection' in result.stderr
    assert 'sources must not be read' not in result.stderr
    assert store.get_run('r2') is None
    # Synthetic operator resolution after establishing the collector has stopped.
    store.update_run_status('r', 'failed', error='operator confirmed stopped')
    result = subprocess.run(cmd, env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    run = store.get_run('r2')
    assert run['result_path'] != str(orphan)
    assert __import__('pathlib').Path(run['result_path']) not in orphaned
    assert run['result_sha256'] == hashlib.sha256(__import__('pathlib').Path(run['result_path']).read_bytes()).hexdigest()
    read = subprocess.run([sys.executable, str(ROOT / 'resume_collected.py'), '--state-db', str(tmp_path / 'state.db'), '--artifacts-dir', str(orphan_dir), '--run-id', 'r2'], env=env, capture_output=True, text=True)
    assert read.returncode == 0, read.stderr
    analysis = tmp_path / 'analysis.json'
    analysis.write_text(json.dumps({'run_id': 'r2', 'artifact_sha256': run['result_sha256'], 'confirmed': True, 'findings': []}))
    commit = subprocess.run([sys.executable, str(ROOT / 'resume_collected.py'), '--state-db', str(tmp_path / 'state.db'), '--artifacts-dir', str(orphan_dir), '--run-id', 'r2', '--analysis', str(analysis)], env=env, capture_output=True, text=True)
    assert commit.returncode == 0, commit.stderr
    assert store.get_run('r2')['status'] == 'committed'
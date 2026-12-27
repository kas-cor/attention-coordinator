import json
import hashlib
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

import pytest

from src.checkpoints import CheckpointStore


ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def collected(tmp_path):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    windows = {'hour': {'status': 'ready', 'from': '1970-01-01T00:01:00Z', 'to': '1970-01-01T00:02:00Z', 'event_ids': []}}
    store.set_checkpoint('hour', 60)
    store.create_run('r', 't', 120, windows)
    artifact = {'schema_version': '1.0', 'run_id': 'r', 'trigger_id': 't', 'cutoff_at': '1970-01-01T00:02:00Z', 'started_at': '1970-01-01T00:02:00Z', 'coordinator_profile_id': 'test', 'status': 'ok', 'windows': windows, 'events': [], 'sources': [{'source': 'gmail', 'status': 'ok', 'complete': True, 'event_count': 0}], 'errors': []}
    artifact['events'] = [{'id': 'gmail:fixture@example.test:msg-1', 'source': 'gmail', 'mailbox': 'fixture@example.test', 'references': {'message_id': '1'}, 'occurred_at': '1970-01-01T00:01:30Z', 'actor': 'a', 'title': 'example', 'content': 'payload'}]
    artifact['windows']['hour']['event_ids'] = ['gmail:fixture@example.test:msg-1']
    artifact['sources'][0]['event_count'] = 1
    directory = tmp_path / 'artifacts'
    directory.mkdir()
    path = directory / 'result.json'
    path.write_text(json.dumps(artifact))
    store.update_run_status('r', 'collected', result_path=str(path), result_sha256=hashlib.sha256(path.read_bytes()).hexdigest())
    # A child interpreter cannot spawn source clients or connect to a network.
    (tmp_path / 'sitecustomize.py').write_text('import socket, subprocess\ndef blocked(*a, **k): raise AssertionError("source access forbidden")\nsocket.socket.connect = blocked\nsocket.socket.connect_ex = blocked\nsubprocess.Popen = blocked\nfrom src.gmail_adapter import GmailAdapter\nfrom src.sessions_adapter import SessionsAdapter\nGmailAdapter.collect = blocked\nSessionsAdapter.collect = blocked\n')
    return store, directory, path, artifact


def invoke(tmp_path, directory, run_id='r'):
    env = dict(os.environ, PYTHONPATH=os.pathsep.join([str(tmp_path), str(ROOT)]))
    return subprocess.run([sys.executable, str(ROOT / 'resume_collected.py'), '--state-db', str(tmp_path / 'state.db'), '--artifacts-dir', str(directory), '--run-id', run_id], capture_output=True, text=True, env=env)


def snapshot(db):
    with sqlite3.connect(db) as conn:
        tables = [row[0] for row in conn.execute("select name from sqlite_master where type='table' order by name")]
        return {table: conn.execute(f'SELECT * FROM "{table}"').fetchall() for table in tables}


def test_cli_returns_exact_collected_run_without_mutation_or_sources(tmp_path, collected):
    store, directory, path, artifact = collected
    before = snapshot(tmp_path / 'state.db')
    result = invoke(tmp_path, directory)
    assert result.returncode == 0, result.stderr
    assert not result.stderr
    returned = json.loads(result.stdout)
    assert returned['run_id'] == artifact['run_id']
    assert returned['events'][0]['content'] == 'payload'
    assert returned['windows'] == artifact['windows']
    assert snapshot(tmp_path / 'state.db') == before
    assert store.get_checkpoint('hour') == 60


@pytest.mark.parametrize('case', ['traversal', 'symlink', 'directory_symlink', 'hardlink', 'missing', 'foreign_run', 'unknown_run', 'non_collected'])
def test_cli_rejects_untrusted_run_or_path(tmp_path, collected, case):
    store, directory, path, artifact = collected
    if case == 'traversal':
        outside = tmp_path / 'outside.json'
        outside.write_text(json.dumps(artifact))
        with store._conn() as conn:
            conn.execute("UPDATE runs SET result_path=? WHERE run_id='r'", (str(directory / '..' / 'outside.json'),))
    elif case == 'symlink':
        path.unlink()
        target = tmp_path / 'outside.json'
        target.write_text(json.dumps(artifact))
        path.symlink_to(target)
    elif case == 'directory_symlink':
        link = tmp_path / 'linked-artifacts'
        link.symlink_to(directory, target_is_directory=True)
        with store._conn() as conn:
            conn.execute("UPDATE runs SET result_path=? WHERE run_id='r'", (str(link / path.name),))
        directory = link
    elif case == 'hardlink':
        os.link(path, tmp_path / 'second-link.json')
    elif case == 'missing':
        path.unlink()
    elif case == 'foreign_run':
        artifact['run_id'] = 'other'
        path.write_text(json.dumps(artifact))
    elif case == 'non_collected':
        with store._conn() as conn:
            conn.execute("UPDATE runs SET status='collecting' WHERE run_id='r'")
    before = snapshot(tmp_path / 'state.db')
    result = invoke(tmp_path, directory, 'unknown' if case == 'unknown_run' else 'r')
    assert result.returncode != 0
    assert not result.stdout.strip()
    assert snapshot(tmp_path / 'state.db') == before
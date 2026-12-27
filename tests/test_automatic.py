"""Synthetic sources only."""
import sqlite3
import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace as NS

import pytest

from src.automatic import prepare_run
from src.checkpoints import CheckpointStore
from src.recovery import load_collected_artifact, finalize_collected_artifact

CFG = dict(gate='enabled', mode='automatic', session_profiles=['alpha'], job_id='hourly')
NEXT = '1970-01-01T02:01:00Z'


def tick(root, instant='1970-01-01T01:01:00Z', cfg=CFG, **changes):
    fire = dict(profile='test', source='builtin', job_id='hourly', scheduled_instant=instant)
    return prepare_run(root, 'test', cfg, NS(**(fire | changes)))


@pytest.fixture
def sandbox(tmp_path, monkeypatch):
    calls = []

    def resolve(name):
        calls.append(name)
        return tmp_path / name

    monkeypatch.setitem(sys.modules, 'hermes_cli.profiles', NS(get_profile_dir=resolve))
    return tmp_path / 'attention-sandbox', calls


def source(root):
    path = root.parent / 'alpha/state.db'
    path.parent.mkdir()
    db = sqlite3.connect(path)
    db.executescript('''
        CREATE TABLE sessions(id TEXT PRIMARY KEY, source TEXT, started_at REAL);
        CREATE TABLE messages(id INTEGER PRIMARY KEY, session_id TEXT, timestamp REAL,
                              role TEXT, content TEXT, tool_name TEXT, tool_call_id TEXT);
        INSERT INTO sessions VALUES ('s','cron',1), ('other','cli',1);
        INSERT INTO messages VALUES (1,'s',59,'user','before',NULL,NULL),
          (2,'s',60,'assistant','start',NULL,NULL), (3,'s',3659.5,'user','inside',NULL,NULL),
          (4,'s',3660,'user','next',NULL,NULL), (5,'other',70,'user','excluded',NULL,NULL);
    ''')
    db.close()
    return path


def bootstrap(root):
    assert tick(root, '1970-01-01T03:01:00+03:00') is None
    store = CheckpointStore(NS(state_db=root / 'state.db'))
    assert store.get_all_checkpoints() == dict.fromkeys(('hour', 'day', 'week'), 60)
    return store


@pytest.mark.parametrize('names', [None, [], 'a', ['../a'], ['test'], ['a', 'a'], [1]])
def test_closed(sandbox, names):
    root, calls = sandbox
    for cfg in [{}, CFG | dict(gate='hold'), CFG | dict(mode='manual'), CFG | dict(session_profiles=names)]:
        assert tick(root, cfg=cfg) is None
    assert not root.exists() and not calls


@pytest.mark.parametrize('bad', [dict(profile='x'), dict(job_id='x'), dict(source='manual'),
                                 dict(instant='now'), dict(instant='1970-01-01T01:01:00')])
def test_untrusted_fire(sandbox, bad):
    root, calls = sandbox
    assert tick(root, **bad) is None
    assert not root.exists() and not calls


def test_read_once_and_resume(sandbox, monkeypatch):
    root, calls = sandbox
    path = source(root)
    store = bootstrap(root)
    assert tick(root, '1970-01-01T01:00:59Z') is None
    assert not calls
    connect = sqlite3.connect
    reads = []

    def check(uri, /, **kwargs):
        if str(uri).startswith('file:'):
            reads.append(uri)
            assert kwargs['uri'] is True
        return connect(uri, **kwargs)

    monkeypatch.setattr(sqlite3, 'connect', check)
    rid = tick(root, cfg=CFG | dict(profiles_root='/ignored'))
    assert rid and store.get_run(rid)['cutoff_at'] == 3660
    result = load_collected_artifact(store, rid)
    assert [e.content for e in result.events] == ['start', 'inside']
    assert result.windows['hour'].event_ids == ['hermes:alpha:s:2', 'hermes:alpha:s:3']
    assert result.windows['day'].status == 'not_due'
    assert tick(root, NEXT) == rid
    assert calls == ['alpha'] and reads == [path.as_uri() + '?mode=ro']
    assert store.get_checkpoint('hour') == 60


def test_empty_commit_and_replay(sandbox):
    root, calls = sandbox
    with sqlite3.connect(source(root)) as db:
        db.execute('DELETE FROM messages')
    store = bootstrap(root)
    rid = tick(root)
    assert rid and store.get_checkpoint('hour') == 60
    finalize_collected_artifact(store, rid, [])
    assert tick(root) is None and calls == ['alpha']
    assert store.get_checkpoint('hour') == 3660 and store.get_checkpoint('week') == 60


@pytest.mark.parametrize('kind', ['missing', 'symlink', 'invalid'])
def test_incomplete_holds(sandbox, kind):
    root, calls = sandbox
    path = source(root)
    store = bootstrap(root)
    if kind == 'symlink':
        (root.parent / 'beta').symlink_to(path.parent)
    elif kind == 'invalid':
        (root.parent / 'beta').mkdir()
        (root.parent / 'beta/state.db').write_bytes(b'invalid')
    assert tick(root, cfg=CFG | dict(session_profiles=['alpha', 'beta'])) is None
    before = calls.copy()
    assert tick(root, NEXT) is None
    assert calls == before and store.get_checkpoint('hour') == 60
    assert not list(root.glob('artifacts/*.json'))


def test_workers(sandbox, monkeypatch):
    root, calls = sandbox
    source(root)
    bootstrap(root)
    started, release = Event(), Event()
    host = sys.modules['hermes_cli.profiles']
    resolve = host.get_profile_dir

    def pause(name):
        started.set()
        assert release.wait(5)
        return resolve(name)

    monkeypatch.setattr(host, 'get_profile_dir', pause)
    with ThreadPoolExecutor(1) as pool:
        worker = pool.submit(tick, root)
        try:
            assert started.wait(3)
            assert tick(root) is None
            assert tick(root, NEXT) is None
        finally:
            release.set()
        assert worker.result() and calls == ['alpha']

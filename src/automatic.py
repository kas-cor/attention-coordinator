"""Opt-in collection for a trusted native cron fire. Never commit findings here."""
import hashlib
import re
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

from src.artifacts import ArtifactManager
from src.checkpoints import CheckpointStore
from src.intervals import WINDOW_ORDER, WindowStatus, compute_windows
from src.recovery import load_collected_artifact
from src.schema import CollectorOutput
from src.sessions_adapter import SessionsAdapter


def _messages(name, start, cutoff):
    # Do not enumerate profiles or trust the source DB to identify its owner.
    from hermes_cli.profiles import get_profile_dir

    path = get_profile_dir(name) / 'state.db'
    if path.resolve(strict=True) != path or not path.is_file() or path.stat().st_nlink != 1:
        raise ValueError('unsafe session database')
    adapter = SessionsAdapter(SimpleNamespace(sessions_enabled=True))
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA trusted_schema=OFF')
        rows = db.execute('''
            SELECT m.id, m.session_id, m.timestamp, m.role, m.content, m.tool_name,
                   m.tool_call_id, s.source
            FROM messages m JOIN sessions s ON s.id=m.session_id
            WHERE m.timestamp>=? AND m.timestamp<? AND s.source IN (?,?,?)
            ORDER BY m.timestamp, m.id
        ''', (start, cutoff, *adapter.SESSION_SOURCES))
        for row in rows:
            event = adapter._message_to_event(name, str(row['session_id']), row['source'], row)
            if event is None:
                raise ValueError('missing message identity')
            yield row['timestamp'], event


def _prepare(config, profile, names, job, cutoff):
    store = CheckpointStore(config)
    with store._conn() as db:
        db.execute('BEGIN IMMEDIATE')
        pending = db.execute('''SELECT run_id, status FROM runs WHERE status NOT IN
            ('committed','completed','processed','cancelled') LIMIT 2''').fetchall()
        if pending:
            if len(pending) != 1 or pending[0]['status'] != 'collected':
                return None
            rid = pending[0]['run_id']
            output = load_collected_artifact(store, rid, artifact_manager=ArtifactManager(
                config, read_only=True))
            if (output.coordinator_profile_id != profile
                    or any(s.source != 'hermes_sessions' for s in output.sources)
                    or any(e.profile_id not in names or e.source != 'hermes_sessions'
                           for e in output.events)):
                return None
            return rid
        checkpoints = dict(db.execute('SELECT window, ts FROM checkpoints'))
        if not checkpoints:
            if not db.execute('SELECT 1 FROM runs LIMIT 1').fetchone():
                db.executemany('INSERT INTO checkpoints(window,ts,updated_at) VALUES(?,?,?)',
                               [(name, cutoff, cutoff) for name in WINDOW_ORDER])
            return None

    if set(checkpoints) != set(WINDOW_ORDER) or max(checkpoints.values()) > cutoff:
        return None
    specs = compute_windows(cutoff, checkpoints, 'from_now')
    ready = [spec for spec in specs.values() if spec.status == WindowStatus.READY]
    if not ready:
        return None
    trigger = f'auto:{profile}:{job}:{cutoff}'
    rid = 'auto-' + hashlib.sha256(trigger.encode()).hexdigest()
    windows = {name: spec.to_dict() for name, spec in specs.items()}
    # create_run atomically rechecks the snapshot AND globally claims collecting.
    # A failed/interrupted read must keep that claim until explicit recovery.
    try:
        rid = store.create_run(rid, trigger, cutoff, windows, checkpoints=checkpoints)
    except RuntimeError:
        return None  # another worker claimed or completed this occurrence
    start = min(spec.from_ts for spec in ready)
    events = []
    for name in names:
        for ts, event in _messages(name, start, cutoff):
            events.append(event)
            for spec in ready:
                if ts >= spec.from_ts:
                    spec.event_ids.append(event.id)
    instant = datetime.fromtimestamp(cutoff, UTC).isoformat()
    output = CollectorOutput(
        schema_version='1.0', run_id=rid, trigger_id=trigger, coordinator_profile_id=profile,
        started_at=datetime.now(UTC).isoformat(), cutoff_at=instant, status='ok', errors=[],
        windows=windows, events=events, sources=[dict(source='hermes_sessions', status='ok',
                                                    complete=True, event_count=len(events))],
    )
    manager = ArtifactManager(config)
    _, path = manager.maybe_store_artifact(output)
    digest = hashlib.sha256(output.to_json(indent=2).encode()).hexdigest()
    if hashlib.sha256(manager.read_artifact_bytes(path)).hexdigest() != digest:
        return None
    store.update_run_status(rid, 'collected', result_path=path, result_sha256=digest)
    return rid


def prepare_run(root: Path, profile: str, cfg: dict, fire) -> str | None:
    """Return a resumable run ID, or None on bootstrap, not due, or HOLD."""
    if cfg.get('gate') != 'enabled' or cfg.get('mode') != 'automatic':
        return None
    names = cfg.get('session_profiles')
    if not isinstance(names, list) or not names:
        return None
    names = tuple(names)
    if (any(not isinstance(n, str) or not re.fullmatch('[a-z0-9][a-z0-9_-]{0,63}', n)
            for n in names) or profile in names or len(set(names)) != len(names)):
        return None
    job = getattr(fire, 'job_id', None)
    if (not isinstance(job, str) or not job or cfg.get('job_id', job) != job
            or getattr(fire, 'source', None) != 'builtin' or getattr(fire, 'profile', None) != profile
            or cfg.get('profile', profile) != profile):
        return None
    try:
        scheduled = datetime.fromisoformat(getattr(fire, 'scheduled_instant', None))
        if scheduled.tzinfo is None or scheduled.timestamp() <= 0:
            return None
        config = SimpleNamespace(state_db=root / 'state.db', artifacts_dir=root / 'artifacts',
                                 max_json_size=0)
        if (root.resolve() != root or config.state_db.is_symlink() or config.artifacts_dir.is_symlink()
                or (config.state_db.exists() and config.state_db.stat().st_nlink != 1)):
            return None
        root.mkdir(mode=0o700, exist_ok=True)
        return _prepare(config, profile, names, job, int(scheduled.timestamp()))
    except (OSError, sqlite3.Error, ValueError, TypeError, OverflowError, ImportError):
        return None

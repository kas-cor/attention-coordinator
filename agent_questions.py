#!/usr/bin/env python3
"""Enqueue reviewed questions for a bound collected run; no reply actions."""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

from src.agent_workflow import enqueue_questions
from src.artifacts import ArtifactManager
from src.notify_adapter import UnifiedNotifyAdapter


class ExistingStore:
    def __init__(self, path):
        self.path = path

    @contextmanager
    def _conn(self):
        conn = sqlite3.connect(self.path.absolute().as_uri() + '?mode=rw', uri=True, timeout=15)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def get_run(self, run_id):
        with self._conn() as conn:
            return conn.execute('SELECT * FROM runs WHERE run_id=?', (run_id,)).fetchone()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-db', type=Path, required=True)
    parser.add_argument('--artifacts-dir', type=Path, required=True)
    parser.add_argument('--analysis', type=Path, required=True)
    parser.add_argument('--notify-cli', type=Path, default=Path('/projects/unified-notify/cli.py'))
    args = parser.parse_args()
    try:
        # No trusted production authorization or isolated CLI sandbox exists yet.
        # A caller-provided profile, CLI path or identity cannot release HOLD.
        raise ValueError('HOLD: question notifications are disabled')
        home = os.environ.get('HERMES_HOME', '')
        if not home or not Path(home).is_absolute() or not Path(home).is_dir():
            raise ValueError('HERMES_HOME must be an existing absolute profile directory')
        if not args.notify_cli.is_absolute() or not args.notify_cli.is_file():
            raise ValueError('official Unified Notify CLI path required')
        manager = ArtifactManager(SimpleNamespace(artifacts_dir=args.artifacts_dir, max_json_size=0), read_only=True)
        analysis = json.loads(args.analysis.read_text(encoding='utf-8'))
        result = enqueue_questions(ExistingStore(args.state_db), manager, analysis,
                                   UnifiedNotifyAdapter([sys.executable, str(args.notify_cli)], home))
        print(json.dumps(result, ensure_ascii=False))
        return 0
    except (ValueError, OSError, sqlite3.Error, KeyError, TypeError, subprocess.SubprocessError) as exc:
        print(f'questions failed: {type(exc).__name__}: {exc}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())

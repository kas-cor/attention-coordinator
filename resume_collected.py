#!/usr/bin/env python3
"""Inspect collected output or commit explicitly confirmed offline analysis; no effects."""
import argparse
import json
import re
from contextlib import contextmanager
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace

from src.artifacts import ArtifactManager
from src.recovery import load_collected_artifact, finalize_collected_artifact


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-db', type=Path, required=True)
    parser.add_argument('--artifacts-dir', type=Path, required=True)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--analysis', type=Path, help='confirmed offline analysis JSON; commits state, never sends effects')
    args = parser.parse_args()
    try:
        if not args.run_id.strip():
            raise ValueError('run ID must not be empty')
        manager = ArtifactManager(SimpleNamespace(artifacts_dir=args.artifacts_dir, max_json_size=0), read_only=True)
        if args.analysis:
            analysis = json.loads(args.analysis.read_text(encoding='utf-8'))
            if (not isinstance(analysis, dict) or analysis.get('run_id') != args.run_id
                    or analysis.get('confirmed') is not True
                    or not isinstance(analysis.get('artifact_sha256'), str)
                    or not re.fullmatch(r'[0-9a-f]{64}', analysis['artifact_sha256'])
                    or not isinstance(analysis.get('findings'), list)
                    or any(not isinstance(f, dict) for f in analysis['findings'])):
                raise ValueError('invalid or unconfirmed analysis')
            class ExistingStore:
                @contextmanager
                def _conn(self):
                    conn = sqlite3.connect(args.state_db.absolute().as_uri() + '?mode=rw', uri=True, timeout=15)
                    conn.row_factory = sqlite3.Row
                    try:
                        with conn:
                            yield conn
                    finally:
                        conn.close()
            finalize_collected_artifact(ExistingStore(), args.run_id, analysis['findings'],
                                        artifact_manager=manager, expected_sha256=analysis['artifact_sha256'])
            print(json.dumps({'run_id': args.run_id, 'status': 'committed', 'external_effects': 'disabled'}))
            return 0
        with sqlite3.connect(args.state_db.absolute().as_uri() + '?mode=ro', uri=True) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute('BEGIN')
            class ReadOnlyStore:
                def get_run(self, run_id):
                    return conn.execute('SELECT * FROM runs WHERE run_id=?', (run_id,)).fetchone()
            output = load_collected_artifact(ReadOnlyStore(), args.run_id, artifact_manager=manager)
        print(output.to_json())
        return 0
    except (ValueError, OSError, sqlite3.Error, KeyError, TypeError) as exc:
        print(f'resume failed: {exc}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())

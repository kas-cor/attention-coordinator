"""HOLD. Consume an existing synthetic collector run; no live mode or reply input."""
import argparse
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace

from src.artifacts import ArtifactManager
from src.checkpoints import CheckpointStore
from src.coordinator import coordinate
from src.notify_adapter import UnifiedNotifyAdapter


def _unique(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError('duplicate JSON key')
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--fixture-root', required=True, type=Path)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--stdin', action='store_true', help='initial decision JSON only')
    args = parser.parse_args()
    root = args.fixture_root.resolve(strict=True)
    cli = Path(os.environ['TEST_UNIFIED_NOTIFY_CLI']).resolve(strict=True)
    home = root / 'offline-queue'
    state = root / 'state.db'
    if (root != args.fixture_root or not root.is_relative_to('/tmp') or root == Path('/tmp')
            or Path.home().resolve() != root or not cli.is_relative_to('/tmp')
            or any(k in os.environ for k in ('HERMES_HOME', 'HERMES_SESSION_ID', 'PYTHONPATH'))
            or not state.is_file() or state.stat().st_nlink != 1
            or any(p.is_symlink() for p in root.rglob('*'))):
        parser.error('HOLD: isolated temporary HOME, state and copied queue CLI required')
    home.mkdir(mode=0o700, exist_ok=True)
    adapter = UnifiedNotifyAdapter([sys.executable, str(cli)], home)
    profile, queue = adapter.correlation_identity()
    if profile != 'default' or not Path(queue).resolve().is_relative_to(home):
        parser.error('HOLD: unexpected queue')
    config = SimpleNamespace(state_db=state, artifacts_dir=root / 'artifacts', max_json_size=0)
    analysis = json.load(sys.stdin, object_pairs_hook=_unique) if args.stdin else None
    if args.stdin and not isinstance(analysis, dict):
        parser.error('expected decisions object')
    result = coordinate(CheckpointStore(config), ArtifactManager(config, read_only=True),
                        args.run_id, adapter, analysis)
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))


if __name__ == '__main__':
    main()

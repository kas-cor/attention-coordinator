#!/usr/bin/env python3
"""Test-only launcher; run only in a networkless container with no real profiles mounted.

The fixture directory is a containment check, not an authorization mechanism.
"""
import json
from pathlib import Path
import sys
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from agent_questions import ExistingStore
from src.agent_workflow import enqueue_questions
from src.artifacts import ArtifactManager
from src.notify_adapter import UnifiedNotifyAdapter


def main():
    try:
        if len(sys.argv) != 2:
            raise ValueError('fixture root required')
        root = Path(sys.argv[1])
        if not root.is_absolute() or root != root.resolve() or not root.is_dir() or not root.is_relative_to(Path('/tmp')) or root == Path('/tmp'):
            raise ValueError('fixture root must be a resolved directory under /tmp')
        def inside(name):
            path = root / name
            if path != path.resolve() or not path.resolve().is_relative_to(root):
                raise ValueError('fixture path escapes root')
            return path
        home = inside('synthetic-home')
        cli = inside('notify/cli.py')
        state = inside('state.db')
        artifacts = inside('artifacts')
        analysis = inside('analysis.json')
        if not home.is_dir() or not cli.is_file() or not state.is_file() or not artifacts.is_dir() or not analysis.is_file():
            raise ValueError('fixture inputs missing')
        adapter = UnifiedNotifyAdapter([sys.executable, str(cli)], home)
        _, queue = adapter.correlation_identity()
        if Path(queue) != inside('synthetic-home/data/unified-notify.sqlite3'):
            raise ValueError('fixture queue outside home')
        manager = ArtifactManager(SimpleNamespace(artifacts_dir=artifacts, max_json_size=0), read_only=True)
        result = enqueue_questions(ExistingStore(state), manager, json.loads(analysis.read_text()), adapter)
        print(json.dumps(result, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f'fixture questions failed: {type(exc).__name__}: {exc}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())

"""Build the installable Hermes subtree, or check it with --check."""
import argparse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'plugins/attention-coordinator'
MODULES = ('review', 'google_read', 'gmail_adapter', 'google_sources', 'automatic', 'intervals', 'sessions_adapter',
           'artifacts', 'checkpoints', 'config', 'coordinator', 'event_notifications',
           'executor', 'native_bot_chat', 'native_telegram', 'notify_correlation',
           'offline_consumer', 'recovery', 'schema')


def files():
    yield 'plugin.yaml', (ROOT / 'plugin.yaml').read_bytes()
    yield '__init__.py', b'from .native.runtime import register_profile as register\n'
    paths = [ROOT / 'src' / (name + '.py') for name in MODULES]
    paths.extend(sorted((ROOT / 'src/native').glob('*.py')))
    for path in paths:
        name = path.relative_to(ROOT / 'src')
        # Relative imports isolate each installed plugin from other plugins named src.
        prefix = '..' if name.parent.name == 'native' else '.'
        yield str(name), path.read_bytes().replace(b'from src.', b'from ' + prefix.encode())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true')
    args = parser.parse_args()
    expected = dict(files())
    extra = {str(p.relative_to(OUT)) for p in OUT.rglob('*')
             if p.is_file() and '__pycache__' not in p.parts} - expected.keys()
    if extra:
        raise SystemExit(f'Unexpected package files: {sorted(extra)}')
    for name, content in expected.items():
        path = OUT / name
        if args.check:
            if not path.exists() or path.read_bytes() != content:
                raise SystemExit(f'Stale package: {name}')
        else:
            path.parent.mkdir(exist_ok=True, parents=True)
            path.write_bytes(content)
    print(f'Package: {len(expected)} files')


if __name__ == '__main__':
    main()
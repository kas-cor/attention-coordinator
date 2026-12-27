import os
import subprocess
import sys

import pytest

from test_resume_collected_cli import ROOT


@pytest.mark.parametrize('case', ['missing', 'outside', 'symlink', 'home_symlink'])
def test_fixture_launcher_rejects_uncontained_root(tmp_path, case):
    root = tmp_path / 'root'
    root.mkdir()
    if case == 'missing':
        args = []
    elif case == 'outside':
        args = ['/']
    elif case == 'home_symlink':
        (root / 'synthetic-home').symlink_to(tmp_path, target_is_directory=True)
        args = [str(root)]
    else:
        link = tmp_path / 'link'
        link.symlink_to(root, target_is_directory=True)
        args = [str(link)]
    result = subprocess.run([sys.executable, str(ROOT / 'tests/fixture_questions_cli.py'), *args],
                            capture_output=True, text=True)
    assert result.returncode != 0
    assert not result.stdout
    assert not (root / 'synthetic-home/data/unified-notify.sqlite3').exists()


def test_production_hold_ignores_fixture_marker_and_rejects_extra_flag(tmp_path):
    marker = tmp_path / 'executed'
    cli = tmp_path / 'cli.py'
    cli.write_text(f'from pathlib import Path; Path({str(marker)!r}).touch()')
    base = [sys.executable, str(ROOT / 'agent_questions.py'), '--state-db', str(tmp_path / 'state.db'),
            '--artifacts-dir', str(tmp_path), '--analysis', str(tmp_path / 'analysis.json'),
            '--notify-cli', str(cli)]
    env = dict(os.environ, HERMES_HOME=str(tmp_path), FIXTURE='1', TEST_MODE='1')
    for suffix in ([], ['--fixture']):
        result = subprocess.run(base + suffix, env=env, capture_output=True, text=True)
        assert result.returncode != 0
        assert not result.stdout
        assert not marker.exists()
        assert not (tmp_path / 'state.db').exists()

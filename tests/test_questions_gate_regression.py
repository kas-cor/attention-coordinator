import json
import os
import subprocess
import sys

from test_offline_consumer_flow import flow
from test_resume_collected_cli import collected, ROOT


def test_questions_cli_defaults_to_hold(flow, tmp_path):
    store, manager, analysis, adapter, _ = flow
    analysis['questions'] = [{'finding_id': 'f', 'title': 'Question', 'body': 'Choose?'}]
    analysis_file = tmp_path / 'analysis.json'
    analysis_file.write_text(json.dumps(analysis))
    command = [sys.executable, str(ROOT / 'agent_questions.py'),
               '--state-db', str(tmp_path / 'state.db'),
               '--artifacts-dir', str(manager.artifacts_dir),
               '--analysis', str(analysis_file),
               '--notify-cli', os.environ['TEST_UNIFIED_NOTIFY_CLI']]
    env = dict(os.environ, HERMES_HOME=adapter.home,
               PYTHONPATH=os.pathsep.join([os.environ['PYTHONPATH'], str(ROOT)]))
    result = subprocess.run(command, env=env, capture_output=True, text=True)
    assert result.returncode != 0, result.stdout
    assert not (tmp_path / 'synthetic-home/data/unified-notify.sqlite3').exists()


def test_hold_never_executes_caller_cli_or_opens_state(tmp_path):
    marker = tmp_path / 'executed'
    cli = tmp_path / 'untrusted-cli.py'
    cli.write_text(f'from pathlib import Path\nPath({str(marker)!r}).write_text("executed")\n')
    state = tmp_path / 'missing-state.db'
    result = subprocess.run(
        [sys.executable, str(ROOT / 'agent_questions.py'), '--state-db', str(state),
         '--artifacts-dir', str(tmp_path / 'missing-artifacts'),
         '--analysis', str(tmp_path / 'missing-analysis.json'), '--notify-cli', str(cli)],
        env=dict(os.environ, HERMES_HOME=str(tmp_path)), capture_output=True, text=True,
    )
    assert result.returncode != 0
    assert 'HOLD' in result.stderr
    assert not marker.exists()
    assert not state.exists()

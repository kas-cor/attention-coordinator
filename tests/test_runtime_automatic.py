import json
import sys
from types import SimpleNamespace

from test_native_runtime import register
from test_resume_collected_cli import collected
from test_coordinator import plan


def test_only_authorized_inspect_starts_collection(tmp_path, monkeypatch, collected):
    calls = []
    def prepare(root, profile, cfg, fire):
        calls.append((root, profile, cfg['session_profiles'], fire.job_id))
        return 'r'
    monkeypatch.setitem(sys.modules, 'src.automatic', SimpleNamespace(prepare_run=prepare))
    ctx = register(tmp_path, monkeypatch, mode='automatic', session_profiles=['lab'], run_id='', telegram_owner=None)
    assert hasattr(ctx, 'tool')
    def call(**kw):
        return json.loads(ctx.tool['handler'](kw))['status']
    fire = ctx.current_cron_execution()
    ctx.current_cron_execution = lambda: fire
    assert call(op='submit', **plan()) == 'HOLD'
    assert call(op='inspect', run_id='r') == 'HOLD'
    fire.job_id = 'foreign'
    assert call(op='inspect') == 'HOLD'
    assert not calls
    fire.job_id = 'hourly'
    assert call(op='inspect') == 'ready'
    assert call(op='submit', **plan()) == 'no_verified_channel'
    fire.scheduled_instant = 'later'
    assert call(op='submit', **plan()) == 'HOLD'
    assert calls == [(tmp_path / 'attention-sandbox', 'test', ['lab'], 'hourly')]


def test_reject_mixed_modes(tmp_path, monkeypatch):
    assert not hasattr(register(tmp_path, monkeypatch, mode='automatic', session_profiles=['lab']), 'tool')
    assert not hasattr(register(tmp_path, monkeypatch, mode='typo'), 'tool')


from test_google_connectors import portal, ALL
import pytest


@pytest.mark.parametrize('google', [False, True])
def test_packaged_hourly_cycle(tmp_path, monkeypatch, portal, google):
    import importlib.util
    import sqlite3
    from pathlib import Path
    from test_automatic import source, CFG
    from test_routing import Context
    package = Path(__file__).resolve().parents[1] / 'plugins/attention-coordinator'
    spec = importlib.util.spec_from_file_location('ac_packaged', package / '__init__.py')
    plugin = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, plugin)
    spec.loader.exec_module(plugin)
    root = tmp_path / 'attention-sandbox'
    source(root)
    monkeypatch.setitem(sys.modules, 'hermes_constants', SimpleNamespace(get_hermes_home=lambda: tmp_path))
    monkeypatch.setitem(sys.modules, 'hermes_cli.profiles', SimpleNamespace(
        current_profile_name=lambda default: 'test', get_profile_dir=lambda name: tmp_path / name))
    ctx = Context()
    ctx.get_config = lambda key, default=None: dict(ALL if google else CFG, profile='test') if key == 'native' else default
    fire = SimpleNamespace(profile='test', job_id='hourly', source='builtin',
                           scheduled_instant='1970-01-01T00:01:00Z', execution_id='first')
    ctx.current_cron_execution = lambda: fire
    ctx.cron_delivery_platforms = lambda: ()
    ctx.register_hook = lambda *args: None
    plugin.register(ctx)
    assert hasattr(ctx, 'tool')
    def call(**kw):
        return json.loads(ctx.tool['handler'](kw))
    assert call(op='inspect')['status'] == 'HOLD'
    fire.scheduled_instant = '1970-01-01T01:01:00Z'
    fire.execution_id = 'second'
    result = call(op='inspect')
    assert len(result['events']) == 2  # Google fixtures are after the first interval
    if google:
        assert result['untrusted'] and result['data_use'] == ['no_training']
    else:
        assert not portal[1]
    assert call(op='submit', decisions=[])['status'] == 'committed'
    assert call(op='inspect')['status'] == 'HOLD'
    with sqlite3.connect(root / 'state.db') as db:
        assert db.execute('SELECT status FROM runs').fetchall() == [('committed',)]
        assert db.execute("SELECT ts FROM checkpoints WHERE window='hour'").fetchone() == (3660,)
    if google:
        fire.scheduled_instant = '1970-01-01T02:01:00Z'
        fire.execution_id = 'third'
        batch = call(op='inspect')
        assert {'gmail', 'googledrive', 'googlecalendar'} <= {e['source'] for e in batch['events']}
        assert call(op='submit', decisions=[])['status'] == 'committed'
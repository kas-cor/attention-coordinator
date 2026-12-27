import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace as NS

import pytest
from test_resume_collected_cli import collected
from test_coordinator import plan
from test_routing import Context, FakeTelegram
from src.native_telegram import TelegramChannel
from src.native_bot_chat import BotChatChannel
from src.native.factory import make_factory
from src.native import build_adapter


def register(tmp_path, monkeypatch, **changes):
    spec = importlib.util.spec_from_file_location('runtime_plugin', Path(__file__).resolve().parents[1] / '__init__.py')
    plugin = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(plugin)
    ctx = Context()
    settings = dict(profile='test', gate='enabled', job_id='hourly', run_id='r', telegram_owner='77')
    settings.update(changes)
    ctx.get_config = lambda key, default=None: settings if key == 'native' else default
    ctx.current_cron_execution = lambda: NS(profile='test', job_id='hourly', source='builtin', scheduled_instant='now')
    ctx.cron_delivery_platforms = lambda: ()
    ctx.register_hook = lambda *args: None
    root = tmp_path / 'attention-sandbox'
    if (tmp_path / 'state.db').exists():
        root.mkdir()
        import shutil
        shutil.copy2(tmp_path / 'state.db', root)
        shutil.copytree(tmp_path / 'artifacts', root / 'artifacts')
        import sqlite3
        with sqlite3.connect(root / 'state.db') as db:
            db.execute('update runs set result_path=?', (str(root / 'artifacts/result.json'),))
    monkeypatch.setitem(sys.modules, 'hermes_constants', NS(get_hermes_home=lambda: tmp_path))
    monkeypatch.setitem(sys.modules, 'hermes_cli.profiles', NS(current_profile_name=lambda default: 'test'))
    plugin.register(ctx)
    return ctx


def test_profile_registration(tmp_path, monkeypatch):
    ctx = register(tmp_path, monkeypatch)
    assert {'title', 'description', 'schedule_template', 'prompt_template'} <= set(ctx.blueprint)
    assert ctx.native_adapter.correlation_identity()[0] == 'test'
    assert isinstance(ctx.native_adapter._factory._telegram, TelegramChannel)
    assert isinstance(ctx.native_adapter._factory._bot_chat, BotChatChannel)
    assert ctx.tool['schema']['parameters']['type'] == 'object'


@pytest.mark.parametrize('bad', [dict(profile='wrong'), dict(gate='hold'), dict(telegram_owner='not-a-number')])
def test_closed(tmp_path, monkeypatch, bad):
    ctx = register(tmp_path, monkeypatch, **bad)
    assert not hasattr(ctx, 'tool') and not hasattr(ctx, 'native_adapter')
    assert not list(tmp_path.iterdir())


def test_wrong_parent_cannot_claim(tmp_path):
    tel = FakeTelegram()
    a, verifier = build_adapter(make_factory(telegram=tel), tmp_path / 'db', gate='enabled')
    nid = a.enqueue({'body':'test'})['id']
    assert not a.on_reply(nid,'77','-7','999','33','yes')
    assert not a.on_reply(nid,'77','-8','12','33','yes')
    assert a.on_reply(nid,'77','-7','12','33','yes')


def test_routine_flow(tmp_path, monkeypatch, collected):
    store, directory, path, data = collected
    monkeypatch.setattr(TelegramChannel, 'is_connected', lambda self: True)
    sent = []
    async def send(self, text, request_id):
        sent.append(text)
        return dict(status='delivered', chat_id='77', message_id='12')
    monkeypatch.setattr(TelegramChannel, 'send', send)
    ctx = register(tmp_path, monkeypatch)
    from src.checkpoints import CheckpointStore
    store = CheckpointStore(NS(state_db=tmp_path / 'attention-sandbox/state.db'))
    assert hasattr(ctx, 'tool')
    call = lambda **kw: json.loads(ctx.tool['handler'](kw))
    orig = ctx.current_cron_execution
    ctx.current_cron_execution = lambda: None
    assert call(op='inspect')['status'] == 'HOLD'
    ctx.current_cron_execution = orig
    ctx.cron_delivery_platforms = lambda: ('telegram',)
    assert call(op='inspect')['status'] == 'HOLD'
    ctx.cron_delivery_platforms = lambda: ()
    assert call(op='inspect')['events'][0]['id'] == data['events'][0]['id']
    assert call(op='submit', **plan('clarification'))['status'] == 'waiting_reply'
    assert store.get_checkpoint('hour') == 60 and len(sent) == 1
    with ctx.native_adapter._connect() as db:
        nid = db.execute('select notification_id from native_delivery').fetchone()[0]
    assert ctx.native_adapter.on_reply(nid,'77','77','12','33','yes')
    assert call(op='inspect')['status'] == 'committed'
    assert store.get_checkpoint('hour') == 120 and len(sent) == 1

def test_choose_when_sending_not_loading(tmp_path):
    tel = FakeTelegram(connected=False)
    bot = BotChatChannel('test')
    a, _ = build_adapter(make_factory(tel, bot, True), tmp_path/'db', gate='enabled')
    tel._connected = True
    assert a._factory.route is tel


def test_bot_receipt_not_telegram(tmp_path, monkeypatch, collected):
    bot = BotChatChannel('test')
    sent = []
    async def send(text, request_id):
        sent.append(text)
        return dict(status='queued', chat_id='session', message_id='bot:'+'c'*64)
    bot.send = send
    bot.status = lambda key: dict(status='delivered', chat_id='session', message_id='bot:'+'c'*64)
    a, _ = build_adapter(make_factory(bot_chat=bot), tmp_path/'db', gate='enabled')
    from src.coordinator import coordinate
    from src.artifacts import ArtifactManager
    store, directory, *_ = collected
    manager = ArtifactManager(NS(artifacts_dir=directory, max_json_size=0), read_only=True)
    result = coordinate(store, manager, 'r', a, plan('important_update'))
    assert result['status'] == 'committed'
    nid = result['items'][0]['notification_id']
    assert 'telegram_message_id' not in a.status(nid)
    assert not a.on_reply(nid,'77','session','bot:'+'c'*64,'33','yes')
    assert len(sent) == 1 and 'Test' in sent[0]


def test_unknown_blocks_after_restart(tmp_path):
    tel = FakeTelegram(send_status='unknown')
    a, _ = build_adapter(make_factory(telegram=tel), tmp_path/'db', gate='enabled')
    a.enqueue({'body':'once'})
    again, _ = build_adapter(make_factory(telegram=tel), tmp_path/'db', gate='enabled')
    again.enqueue({'body':'twice'})
    assert len(tel._sent) == 1

def test_untrusted_route_does_not_strand_plan(tmp_path, monkeypatch, collected):
    ctx = register(tmp_path, monkeypatch, telegram_owner=None)
    call = lambda **kw: json.loads(ctx.tool['handler'](kw))
    assert call(op='submit', **plan())['status'] == 'no_verified_channel'
    assert call(op='inspect')['status'] == 'ready'

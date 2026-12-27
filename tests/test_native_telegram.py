"""Stock-shaped Telegram events and synthetic transport; real native routing/SQLite."""
import asyncio
from enum import Enum
import sys
from types import SimpleNamespace as NS
import weakref

import pytest

from src.native import build_adapter, make_factory
from src.native_telegram import TelegramChannel


class Platform(Enum):
    TELEGRAM = 'telegram'


class Transport:
    is_connected = True
    _bot = NS(id=53)

    def __init__(self):
        self.calls = []
        self.result = NS(success=True, message_id='41', raw_response={'message_ids': ['41']})

    async def send(self, *, chat_id, content):
        self.calls.append((asyncio.get_running_loop(), chat_id, content))
        if isinstance(self.result, Exception):
            raise self.result
        return self.result


def channel(**kwargs):
    return TelegramChannel(profile='lab', owner_user_id='77', chat_id='-7', **kwargs)


def test_restart_recovers_only_sent_parent(tmp_path):
    db = tmp_path / 'native.db'
    transport = Transport()
    sender = channel()
    assert hasattr(sender, 'bind_storage')
    sender.bind_storage(db)
    sender._transport = lambda: (None, None, transport, '53')
    assert asyncio.run(sender.send('hello', 'req'))['status'] == 'delivered'
    again = channel()
    again.bind_storage(db)
    assert again.status('req')['message_id'] == '41'
    assert again._sent_by_message_id['41'] == 'req'
    assert again._sent['req'].bot_id == '53'
    assert not again._anchors
    again._transport = sender._transport
    assert asyncio.run(again.send('changed', 'req'))['status'] == 'unknown'
    assert len(transport.calls) == 1
    foreign = TelegramChannel(profile='lab', owner_user_id='78', chat_id='-7')
    foreign.bind_storage(db)
    assert foreign.status('req') is None


def test_profile_and_loop(monkeypatch, tmp_path):
    async def run():
        loop = asyncio.get_running_loop()
        transport = Transport()
        runner = NS(_gateway_loop=loop, adapters={Platform.TELEGRAM: Transport()},
                    _authorization_adapter=lambda platform, profile: transport if (
                        platform is Platform.TELEGRAM and profile == 'lab') else None,
                    _shared_bot_target_allowed=lambda *args: args == (Platform.TELEGRAM, 'lab', '-7', None))
        monkeypatch.setitem(sys.modules, 'gateway.config', NS(Platform=Platform))
        monkeypatch.setitem(sys.modules, 'gateway.run', NS(_gateway_runner_ref=lambda: runner))
        ch = channel()
        factory = make_factory(telegram=ch, bot_chat=NS(name='other'), use_telegram=True)
        assert factory.selected == 'telegram'
        assert ch.trusted_actor() == '77'
        adapter, _ = build_adapter(factory, tmp_path/'lab.db', profile='lab', gate='enabled')
        result = await asyncio.to_thread(adapter.enqueue, {'body': 'hello'})
        assert adapter.status(result['id'])['telegram_message_id'] == 41
        assert transport.calls == [(loop, '-7', 'hello')]
        assert ch.status(result['id']) == {'status': 'delivered', 'message_id': '41', 'chat_id': '-7'}
        runner._shared_bot_target_allowed = lambda *args: False
        assert not ch.is_connected()
        runner._authorization_adapter = lambda *args: None
        runner._shared_bot_target_allowed = lambda *args: True
        assert (await ch.send('x', 'other'))['status'] == 'unavailable'
        assert not runner.adapters[Platform.TELEGRAM].calls
        runner._authorization_adapter = lambda *args: transport
        runner._gateway_loop = None
        assert not ch.is_connected()
    asyncio.run(run())


@pytest.mark.parametrize('result', [RuntimeError('failed'), NS(success=False, message_id=42),
    NS(message_id='42'), NS(success=True, message_id=None), NS(success=True, message_id='-1'),
    NS(success=True, message_id='42', raw_response={'partial_overflow': True})])
def test_no_uncertain_parent(result):
    transport = Transport()
    transport.result = result
    ch = channel(adapter=transport)
    assert asyncio.run(ch.send('hello', 'request'))['status'] == 'unknown'
    assert len(transport.calls) == 1 and ch.status('request') is None


def test_disconnected_and_missing_callback():
    transport = Transport()
    transport.is_connected = False
    ch = channel(adapter=transport)
    assert not ch.is_connected()
    assert asyncio.run(ch.send('hello', 'request'))['status'] == 'unavailable'
    assert not transport.calls
    with pytest.raises(ValueError):
        ch.register(NS())


@pytest.mark.parametrize('owner,chat', [('', '-7'), ('user', '-7'), ('0', '-7'), ('77', '@public'), ('77', '')])
def test_numeric_identity(owner, chat):
    with pytest.raises(ValueError):
        TelegramChannel(profile='lab', owner_user_id=owner, chat_id=chat)

@pytest.fixture
def chain(tmp_path):
    transport = Transport()
    ch = channel(adapter=transport)
    factory = make_factory(telegram=ch, use_telegram=True)
    adapter, verifier = build_adapter(factory, tmp_path/'reply.db', profile='lab', gate='enabled')
    hooks = {}
    factory.register_with_context(NS(register_hook=hooks.__setitem__), adapter.on_reply)
    text = 'APPROVE ' + 'a'*64
    request = adapter.enqueue({'body': 'Decision: ' + text})['id']
    source = NS(platform=Platform.TELEGRAM, chat_id='-7', user_id='77', message_id='42',
                thread_id=None, profile='lab', is_bot=False, _transport_adapter_ref=weakref.ref(transport))
    parent = NS(chat=NS(id=-7), message_id=41, from_user=NS(id=53, is_bot=True), sender_chat=None)
    raw = NS(message_id=42, chat=NS(id=-7), from_user=NS(id=77, is_bot=False), sender_chat=None,
             reply_to_message=parent, text=text, forward_origin=None, edit_date=None)
    event = NS(message_id='42', source=source, raw_message=raw, text=text, reply_to_message_id='41',
               reply_to_is_own_message=False, internal=False)
    # SessionSource.to_dict() omits is_bot and the weak reference.
    snapshot = dict(platform='telegram', chat_id='-7', user_id='77', message_id='42',
                    profile='lab', thread_id=None)
    post = dict(source=snapshot, platform='telegram', session_key='k', message_id='42', text=text)
    return NS(hooks=hooks, adapter=adapter, verifier=verifier, request=request, event=event, raw=raw,
              source=source, parent=parent, post=post, transport=transport,
              before=lambda: hooks['pre_gateway_dispatch'](event=event, gateway=None, session_store=None),
              after=lambda: hooks['post_gateway_admission'](**post))


def test_admitted_personal_reply(chain):
    assert chain.after() is None
    assert chain.before() is None
    assert chain.after() == {'action': 'handled'}
    row = chain.adapter.fetch_reply(chain.request)
    assert (row['channel'], row['actor_ref'], row['reply_message_id']) == ('telegram', '77', '42')
    receipt = chain.verifier.verified_receipt(chain.request)
    assert receipt['answer'] == chain.event.text
    assert receipt['sender_id'] == 77 and receipt['telegram_message_id'] == 41
    assert chain.after() is None
    chain.before()
    assert chain.after() is None


@pytest.mark.parametrize('path,value', [
    ('source.platform', 'other'), ('source.user_id', '99'), ('source.profile', 'other'),
    ('source.profile', None), ('source.chat_id', '-8'), ('source.is_bot', True),
    ('source._transport_adapter_ref', lambda: None), ('source.message_id', '43'),
    ('event.internal', True), ('event.raw_message', None), ('event.reply_to_message_id', '39'),
    ('raw.from_user.is_bot', True), ('raw.from_user.id', 100), ('raw.sender_chat', NS(id=-8)),
    ('raw.edit_date', 1), ('raw.forward_origin', NS()), ('raw.text', 'different'),
    ('raw.chat.id', -8), ('raw.message_id', 48), ('parent.message_id', 39),
    ('parent.from_user.id', 54), ('parent.from_user.is_bot', False), ('parent.chat.id', -8),
    ('post.source.user_id', '100'), ('post.source.chat_id', '-8'), ('post.platform', 'other'),
    ('post.source.platform', 'other'), ('post.source.profile', None), ('post.source.thread_id', '8'),
    ('post.source.message_id', '43'), ('post.text', 'APPROVE ' + 'b'*64),
])
def test_invalid_reply_never_stored(chain, path, value):
    # A truthy own-message flag is not proof of a real Telegram reply.
    chain.event.reply_to_is_own_message = True
    obj = chain
    *parts, field = path.split('.')
    for part in parts:
        obj = obj[part] if isinstance(obj, dict) else getattr(obj, part)
    if isinstance(obj, dict):
        obj[field] = value
    else:
        setattr(obj, field, value)
    chain.before()
    assert chain.after() is None
    assert chain.adapter.fetch_reply(chain.request) is None


def test_stale_anchor_not_reused(chain, monkeypatch):
    chain.before()
    monkeypatch.setattr('src.native_telegram.time.monotonic', lambda: 1e12)
    assert chain.after() is None
    assert chain.adapter.fetch_reply(chain.request) is None


def test_other_chat_same_message_number_does_not_consume_anchor(chain):
    chain.before()
    post = chain.hooks['post_gateway_admission']
    foreign = dict(chain.post, source=dict(chain.post['source'], chat_id='-8'))
    assert post(**foreign) is None
    assert chain.after() == {'action': 'handled'}


def test_malformed_edit_invalidates_previous_observation(chain):
    chain.before()
    chain.raw.edit_date = 1
    chain.before()
    assert chain.after() is None
    assert chain.adapter.fetch_reply(chain.request) is None

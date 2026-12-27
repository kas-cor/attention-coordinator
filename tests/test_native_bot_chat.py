"""Offline stock API contract; no gateway, host profile or relay access."""
import asyncio
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from src.native.factory import make_factory
from src.native.routing import GATE_ENABLED, NativeNotifyAdapter, NativeReplyVerifier
from src.native_bot_chat import BotChatChannel


class PreDialError(ValueError):
    pass


@pytest.fixture
def stock(tmp_path, monkeypatch):
    home = tmp_path / 'profiles' / 'work'
    owner = dict(profile_home=str(home), session_id='', live_session_id='',
                 canonical=True, lease_id='instance')
    profiles = SimpleNamespace(get_profile_dir=Mock(return_value=home),
                               profile_matches_home=Mock(return_value=True))
    api = SimpleNamespace(find_canonical_live_owner=Mock(return_value=owner),
                          read_delivery_result=Mock(return_value=None),
                          PreDialError=PreDialError)

    def deliver(profile_home, pinned, message, *, delivery_id, presentation):
        assert presentation == 'notice' and pinned is owner and profile_home == home
        return dict(status='settled', delivery_id=delivery_id, message=message,
                    profile_home=str(home), session_id='created', admission_id='adm',
                    reply='APPROVE ' + 'a' * 64)

    api.deliver_to_live_owner = Mock(side_effect=deliver)
    api.profiles = profiles
    api.push = AsyncMock(return_value={'success': True, 'platform': 'push'})
    api.config = SimpleNamespace(enabled=True)
    registry = Mock()
    registry.get.return_value = SimpleNamespace(standalone_sender_fn=api.push)
    config = SimpleNamespace(Platform=str, load_gateway_config=lambda: SimpleNamespace(
        platforms={'push': api.config}))
    for package, modules in [('bots', {'live_delivery': api}),
                             ('hermes_cli', {'profiles': profiles}),
                             ('gateway', {'config': config, 'platform_registry':
                                          SimpleNamespace(platform_registry=registry)})]:
        monkeypatch.setitem(sys.modules, package, SimpleNamespace(**modules))
        for name, module in modules.items():
            monkeypatch.setitem(sys.modules, package + '.' + name, module)
    return api


def send(channel):
    return asyncio.run(channel.send('notice', 'req'))


def test_informational_without_trusted_auth(stock, tmp_path):
    ch = BotChatChannel(profile='work')
    assert not ch.is_authorized() and ch.trusted_actor() is None
    assert ch.correlation_identity() == ('work', 'bot_chat:work')
    factory = make_factory(bot_chat=ch)
    adapter = NativeNotifyAdapter(factory, str(tmp_path / 'db'), profile='work', gate=GATE_ENABLED)
    ctx = Mock()
    ch.register(ctx, on_reply=adapter.on_reply)
    ctx.register_hook.assert_not_called()
    res = adapter.enqueue({'body': 'notice'})
    assert res['inserted'] and res['status'] == 'pending'
    receipt = ch.status(res['id'])
    assert receipt['chat_id'] == 'created'
    assert receipt['message_id'].startswith('bot:')
    # Even a direct callback bypassing the channel must not produce approval.
    adapter.on_reply(res['id'], '707', 'created', 'p', '123', 'APPROVE ' + 'a' * 64)
    assert NativeReplyVerifier(adapter, {res['id']: 'a' * 64}).verified_receipt(res['id']) is None
    assert NativeReplyVerifier(adapter).verified_receipt(res['id']) is None
    stock.push.assert_not_called()


@pytest.mark.parametrize('state', ['queued', 'claimed'])
def test_queue_only_settles_on_receipt(stock, state, tmp_path):
    ch = BotChatChannel('work')
    assert hasattr(ch, 'bind_storage')
    ch.bind_storage(tmp_path / 'native.db')
    deliver = stock.deliver_to_live_owner.side_effect
    receipt = {}

    def queue(*args, **kwargs):
        receipt.update(deliver(*args, **kwargs), status=state)
        return receipt

    stock.deliver_to_live_owner.side_effect = queue
    assert send(ch)['status'] == 'queued'
    stock.read_delivery_result.return_value = receipt
    assert ch.status('req')['status'] == 'queued'
    ch = BotChatChannel('work')
    ch.bind_storage(tmp_path / 'native.db')
    assert ch.status('req')['status'] == 'queued'
    receipt['status'] = 'settled'
    assert ch.status('req')['status'] == 'delivered'
    receipt['session_id'] = 'wrong'
    wrong = BotChatChannel('work')
    wrong.bind_storage(tmp_path / 'native.db')
    assert wrong.status('req')['status'] == 'unknown'
    stock.deliver_to_live_owner.assert_called_once()


@pytest.mark.parametrize('failure', [PreDialError(), TimeoutError(), ValueError()])
def test_only_predial_safe_to_fallback(stock, failure):
    stock.deliver_to_live_owner.side_effect = failure
    expected = 'unavailable' if isinstance(failure, PreDialError) else 'unknown'
    assert send(BotChatChannel('work'))['status'] == expected


@pytest.mark.parametrize('field', ['message', 'delivery_id', 'profile_home', 'status', 'session_id'])
def test_mismatched_or_ambiguous_admission(stock, field):
    deliver = stock.deliver_to_live_owner.side_effect
    stock.deliver_to_live_owner.side_effect = lambda *a, **kw: {
        **deliver(*a, **kw), field: ''}
    assert send(BotChatChannel('work', mobile_push=True))['status'] == 'unknown'
    stock.push.assert_not_called()


def test_no_home_fallback_or_missing_owner(stock):
    stock.profiles.get_profile_dir.side_effect = ValueError()
    assert send(BotChatChannel('work'))['status'] == 'unavailable'
    stock.find_canonical_live_owner.assert_not_called()
    stock.profiles.get_profile_dir.side_effect = None
    stock.find_canonical_live_owner.return_value = None
    assert send(BotChatChannel('work'))['status'] == 'unavailable'
    stock.deliver_to_live_owner.assert_not_called()


@pytest.mark.parametrize('enabled, same_home, count', [(True, True, 1), (False, True, 0), (True, False, 0)])
def test_push_opt_in_best_effort_no_replay(stock, enabled, same_home, count):
    stock.config.enabled = enabled
    stock.profiles.profile_matches_home.return_value = same_home
    stock.push.side_effect = TimeoutError('relay')
    ch = BotChatChannel('work', mobile_push=True)
    assert send(ch)['status'] == 'delivered'
    assert stock.push.await_count == count
    if count:
        stock.push.assert_awaited_once_with(stock.config, 'created', 'notice')
    stock.read_delivery_result.return_value = stock.deliver_to_live_owner.side_effect(
        *stock.deliver_to_live_owner.call_args.args, **stock.deliver_to_live_owner.call_args.kwargs)
    assert send(BotChatChannel('work', mobile_push=True))['status'] == 'delivered'
    stock.deliver_to_live_owner.assert_called_once()
    assert stock.push.await_count == count

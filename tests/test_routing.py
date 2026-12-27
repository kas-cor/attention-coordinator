"""Native routing tests: HOLD gates, channel selection, reply authorization.

Two layers:
- unit tests over ``NativeNotifyAdapter`` / ``ChannelFactory`` with fake
  transports (no real Telegram/Bot Chat API, no Unified Notify CLI);
- full-path tests through the public entrypoint ``coordinate()`` with the
  native adapter, the native verifier and a fake channel transport.

Legacy tests in tests/test_*.py are unchanged and run independently.
"""
import argparse
import hashlib
import importlib.util
import json
import os
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from src.artifacts import ArtifactManager
from src.coordinator import coordinate
from src.event_notifications import digest
from src.native import register as native_register
from src.native.channels import Channel
from src.native.factory import make_factory
from src.native.routing import NativeNotifyAdapter, NativeReplyVerifier
from test_resume_collected_cli import collected  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
DIGEST = hashlib.sha256(b'decision').hexdigest()
APPROVAL_BODY = 'please approve\\nReply exactly: APPROVE ' + DIGEST


# -----------------------------------------------------------------------
# Fake channels (contract: async send, register(ctx, on_reply), trusted_actor)
# -----------------------------------------------------------------------

class FakeTelegram(Channel):
    """Fake TelegramChannel: sends to the configured owner user_id."""

    def __init__(self, owner_id='77', connected=True, authorized=True,
                 message_id='12', chat_id='-7', send_status=None):
        self.owner_id = owner_id
        self.message_id = message_id
        self.chat_id = chat_id
        self.send_status = send_status
        self._connected = connected
        self._authorized = authorized
        self._sent = []
        self._on_reply = None

    @property
    def name(self):
        return 'telegram'

    def is_authorized(self):
        return self._authorized

    def is_connected(self):
        return self._connected

    def trusted_actor(self):
        return self.owner_id

    async def send(self, text, request_id):
        self._sent.append((text, request_id))
        if not self._authorized:
            return {'status': 'unavailable', 'message_id': '', 'chat_id': ''}
        if self.send_status is not None:
            return {'status': self.send_status, 'message_id': '', 'chat_id': ''}
        return {'status': 'delivered', 'message_id': self.message_id, 'chat_id': self.chat_id}

    def register(self, ctx, on_reply=None):
        self._on_reply = on_reply

    def reply(self, request_id, actor_id, text):
        """Simulate the channel's verified hook; calls on_reply by keyword."""
        if self._on_reply is None:
            return False
        return self._on_reply(request_id=request_id, actor_id=actor_id, chat_id=self.chat_id,
                              parent_id=self.message_id, message_id=self.message_id, text=text)


class FakeBotChat(Channel):
    """Fake BotChatChannel: stock push; no permissions without trusted auth."""

    def __init__(self, authorized=True, actor_id='77', message_id='55', chat_id='bot-chat-7'):
        self.actor_id = actor_id
        self.message_id = message_id
        self.chat_id = chat_id
        self._authorized = authorized
        self._sent = []
        self._on_reply = None

    @property
    def name(self):
        return 'bot_chat'

    def is_authorized(self):
        return self._authorized

    def is_connected(self):
        return True

    def trusted_actor(self):
        return self.actor_id if self._authorized else ''

    async def send(self, text, request_id):
        self._sent.append((text, request_id))
        if not self._authorized:
            return {'status': 'unavailable', 'message_id': '', 'chat_id': ''}
        return {'status': 'delivered', 'message_id': self.message_id, 'chat_id': self.chat_id}

    def register(self, ctx, on_reply=None):
        self._on_reply = on_reply

    def reply(self, request_id, actor_id, text):
        if self._on_reply is None:
            return False
        return self._on_reply(request_id=request_id, actor_id=actor_id, chat_id=self.chat_id,
                              parent_id=self.message_id, message_id=self.message_id, text=text)


# -----------------------------------------------------------------------
# Plugin context + helpers
# -----------------------------------------------------------------------

class Context:
    def __init__(self):
        self.config = {}
        self.get_config = self.config.get

    def register_cli_command(self, name, help, setup_fn, handler_fn):
        self.parser = argparse.ArgumentParser()
        setup_fn(self.parser)
        self.cli = lambda *args: handler_fn(self.parser.parse_args(list(args)))

    def register_automation_blueprint(self, key, **kwargs):
        self.blueprint = {'key': key, **kwargs}

    def register_tool(self, **kwargs):
        self.tool = kwargs


def _adapter(tmp_path, *, telegram=None, bot_chat=None, use_telegram=False, gate='enabled'):
    factory = make_factory(telegram=telegram, bot_chat=bot_chat, use_telegram=use_telegram)
    adapter = NativeNotifyAdapter(factory, tmp_path / 'native.db', gate=gate)
    for channel in (telegram, bot_chat):
        if channel is not None:
            channel.register(None, on_reply=adapter.on_reply)
    return factory, adapter


def _delivered(tmp_path, body=APPROVAL_BODY, **kw):
    tel = FakeTelegram(**kw)
    factory, adapter = _adapter(tmp_path, telegram=tel, use_telegram=True)
    result = adapter.enqueue({'title': 'approval: Test', 'body': body})
    assert result['status'] == 'pending' and result['inserted'] is True
    return adapter, tel, result['id']


# -----------------------------------------------------------------------
# Plugin registration / HOLD gate
# -----------------------------------------------------------------------

def test_package_hold(capsys, monkeypatch):
    assert (ROOT / 'plugin.yaml').exists()
    spec = importlib.util.spec_from_file_location('plugin_under_test', ROOT / '__init__.py')
    plugin = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, plugin)
    spec.loader.exec_module(plugin)
    ctx = Context()
    plugin.register(ctx)
    ctx.cli('poll', 'r')
    assert json.loads(capsys.readouterr().out) == {'status': 'HOLD'}
    assert ctx.blueprint['deliver_default'] == 'local'
    assert not hasattr(ctx, 'tool')


def test_register_with_factory_reports_real_gate(tmp_path, capsys):
    tel = FakeTelegram()
    factory = make_factory(telegram=tel, use_telegram=True)
    ctx = Context()
    adapter = native_register(ctx, factory=factory, db_path=tmp_path / 'native.db', profile='p1')
    assert ctx.native_adapter is adapter
    assert tel._on_reply == adapter.on_reply  # reply hook wired by registration
    assert adapter.gate() == 'hold'
    ctx.cli('poll')
    assert json.loads(capsys.readouterr().out) == {'status': 'HOLD', 'route': 'telegram', 'blocked': False}
    adapter.set_gate('enabled')
    ctx.cli('poll')
    assert json.loads(capsys.readouterr().out)['status'] == 'ENABLED'
    assert not hasattr(ctx, 'tool')


def test_hold_gate_no_sends(tmp_path):
    tel = FakeTelegram()
    bot = FakeBotChat()
    factory, adapter = _adapter(tmp_path, telegram=tel, bot_chat=bot, use_telegram=True, gate='hold')
    result = adapter.enqueue({'body': 'test', 'run': 'r1'})
    assert result['status'] == 'pending' and result['inserted'] is True
    assert len(tel._sent) == 0 and len(bot._sent) == 0
    st = adapter.status(result['id'])
    assert st == {'id': result['id'], 'status': 'pending', 'origin_profile': 'isolated'}
    assert adapter.gate() == 'hold'
    assert adapter.poll() == {'status': 'HOLD'}


def test_hold_gate_cannot_set_invalid(tmp_path):
    factory = make_factory(telegram=FakeTelegram())
    adapter = NativeNotifyAdapter(factory, tmp_path / 'db', gate='hold')
    with pytest.raises(ValueError, match='gate must be'):
        adapter.set_gate('bogus')


def test_gate_persists_across_instances(tmp_path):
    db = tmp_path / 'db'
    factory = make_factory(telegram=FakeTelegram())
    adapter1 = NativeNotifyAdapter(factory, db, gate='hold')
    adapter1.set_gate('enabled')

    adapter2 = NativeNotifyAdapter(factory, db, gate='hold')
    assert adapter2.gate() == 'enabled'


# -----------------------------------------------------------------------
# Channel selection + pre-attempt fallback + unknown block
# -----------------------------------------------------------------------

def test_telegram_preferred_when_configured(tmp_path):
    tel = FakeTelegram()
    bot = FakeBotChat(authorized=True)
    factory, adapter = _adapter(tmp_path, telegram=tel, bot_chat=bot, use_telegram=True)
    assert factory.selected == 'telegram'
    result = adapter.enqueue({'body': 'hi'})
    assert result['status'] == 'pending' and result['inserted'] is True
    delivery = adapter.status(result['id'])
    assert delivery == {'id': result['id'], 'origin_profile': 'isolated', 'status': 'delivered',
                        'telegram_chat_id': '-7', 'telegram_message_id': 12}
    assert len(tel._sent) == 1 and len(bot._sent) == 0
    assert adapter.reply_outcome(result['id']) is None


def test_bot_chat_when_no_telegram_configured(tmp_path):
    bot = FakeBotChat(authorized=True)
    factory, adapter = _adapter(tmp_path, telegram=None, bot_chat=bot, use_telegram=False)
    assert factory.selected == 'bot_chat'
    result = adapter.enqueue({'body': 'hi'})
    assert result['status'] == 'pending' and result['inserted'] is True
    delivery = adapter.status(result['id'])
    assert delivery['status'] == 'delivered'
    assert delivery['telegram_chat_id'] == 'bot-chat-7' and delivery['telegram_message_id'] == 55
    assert len(bot._sent) == 1


def test_disconnected_telegram_selects_bot_chat(tmp_path):
    tel = FakeTelegram(connected=False)
    bot = FakeBotChat(authorized=True)
    factory, adapter = _adapter(tmp_path, telegram=tel, bot_chat=bot, use_telegram=True)
    assert factory.selected == 'bot_chat'
    result = adapter.enqueue({'body': 'hi'})
    assert result['status'] == 'pending'
    assert len(tel._sent) == 0 and len(bot._sent) == 1
    assert adapter.status(result['id'])['status'] == 'delivered'


def test_unavailable_falls_back_to_bot_chat_once(tmp_path):
    tel = FakeTelegram(send_status='unavailable')
    bot = FakeBotChat(authorized=True)
    factory, adapter = _adapter(tmp_path, telegram=tel, bot_chat=bot, use_telegram=True)
    result = adapter.enqueue({'body': 'hi'})
    assert result['status'] == 'pending' and result['inserted'] is True
    assert len(tel._sent) == 1 and len(bot._sent) == 1
    assert factory.blocked is False
    delivery = adapter.status(result['id'])
    assert delivery['status'] == 'delivered' and delivery['telegram_chat_id'] == 'bot-chat-7'
    # The next request tries the primary again and may fall back again.
    adapter.enqueue({'body': 'again'})
    assert len(tel._sent) == 2 and len(bot._sent) == 2


def test_unavailable_without_alternate_is_retryable_not_blocked(tmp_path):
    tel = FakeTelegram(send_status='unavailable')
    factory, adapter = _adapter(tmp_path, telegram=tel, use_telegram=True)
    result = adapter.enqueue({'body': 'hi'})
    assert result['status'] == 'unavailable' and result['inserted'] is False
    assert factory.blocked is False
    assert adapter.status(result['id'])['status'] == 'unavailable'
    adapter.enqueue({'body': 'again'})
    assert len(tel._sent) == 2


def test_unknown_blocks_without_fallback(tmp_path):
    tel = FakeTelegram(send_status='unknown')
    bot = FakeBotChat(authorized=True)
    factory, adapter = _adapter(tmp_path, telegram=tel, bot_chat=bot, use_telegram=True)
    result = adapter.enqueue({'body': 'hi'})
    assert result['status'] == 'unknown' and result['inserted'] is False
    assert factory.blocked is True
    assert len(tel._sent) == 1 and len(bot._sent) == 0  # no fallback after unknown
    assert adapter.status(result['id'])['status'] == 'unknown'
    # Blocked route: no further transport call.
    result2 = adapter.enqueue({'body': 'again'})
    assert result2['status'] == 'unknown' and result2['inserted'] is False
    assert len(tel._sent) == 1 and len(bot._sent) == 0


def test_queued_is_successful_enqueue(tmp_path):
    tel = FakeTelegram(send_status='queued')
    factory, adapter = _adapter(tmp_path, telegram=tel, use_telegram=True)
    result = adapter.enqueue({'body': 'hi\\nReply exactly: APPROVE ' + DIGEST})
    assert result['status'] == 'enqueued' and result['inserted'] is True
    assert adapter.status(result['id'])['status'] == 'pending'
    assert tel.reply(result['id'], '77', 'APPROVE ' + DIGEST) is False
    assert adapter.reply_outcome(result['id']) is None
    assert NativeReplyVerifier(adapter).verified_receipt(result['id']) is None


def test_bot_chat_without_authorization_unavailable(tmp_path):
    bot = FakeBotChat(authorized=False)
    factory, adapter = _adapter(tmp_path, telegram=None, bot_chat=bot, use_telegram=False)
    result = adapter.enqueue({'body': APPROVAL_BODY})
    assert result['status'] == 'unavailable' and result['inserted'] is False
    assert factory.blocked is False
    assert adapter.status(result['id'])['status'] == 'unavailable'
    # Bot Chat without trusted authorization grants no permissions.
    assert bot.reply(result['id'], '77', 'APPROVE ' + DIGEST) is False
    assert NativeReplyVerifier(adapter).verified_receipt(result['id']) is None


# -----------------------------------------------------------------------
# Replies: trusted identity, one-shot correlation, expiry, non-approvals
# -----------------------------------------------------------------------

def test_approve_receipt_carries_exact_answer(tmp_path):
    adapter, tel, nid = _delivered(tmp_path)
    assert tel.reply(nid, '77', 'APPROVE ' + DIGEST) is True
    verifier = NativeReplyVerifier(adapter)
    receipt = verifier.verified_receipt(nid)
    assert receipt == {
        'notification_id': nid,
        'origin_profile': 'isolated',
        'session': os.environ.get('HERMES_SESSION_ID'),
        'telegram_chat_id': '-7',
        'telegram_message_id': 12,
        'sender_id': 77,
        'is_bot': False,
        'sender_chat': None,
        'receipt_id': receipt['receipt_id'],
        'answer': 'APPROVE ' + DIGEST,
        'decision_sha256': DIGEST,
    }
    assert receipt['receipt_id'].startswith('nrx-')
    assert verifier.owner_id == 77 and verifier.chat_id == '-7'
    assert adapter.reply_outcome(nid) == 'approved'
    # transport state is unchanged: still delivered
    assert adapter.status(nid)['status'] == 'delivered'


def test_deny_is_not_authorization(tmp_path):
    adapter, tel, nid = _delivered(tmp_path)
    assert tel.reply(nid, '77', 'DENY') is True
    receipt = NativeReplyVerifier(adapter).verified_receipt(nid)
    assert receipt['answer'] == 'DENY'
    assert receipt['answer'] != 'APPROVE ' + DIGEST
    assert adapter.reply_outcome(nid) == 'denied'


def test_clarify_is_not_authorization(tmp_path):
    adapter, tel, nid = _delivered(tmp_path)
    assert tel.reply(nid, '77', 'CLARIFY which project?') is True
    receipt = NativeReplyVerifier(adapter).verified_receipt(nid)
    assert receipt['answer'] == 'CLARIFY which project?'
    assert receipt['answer'] != 'APPROVE ' + DIGEST
    assert adapter.reply_outcome(nid) == 'clarified'


def test_repeat_reply_is_rejected(tmp_path):
    adapter, tel, nid = _delivered(tmp_path)
    assert tel.reply(nid, '77', 'DENY') is True
    # A repeat (even a well-formed APPROVE) is not a new permission.
    assert tel.reply(nid, '77', 'APPROVE ' + DIGEST) is False
    assert adapter.reply_outcome(nid) == 'denied'
    assert NativeReplyVerifier(adapter).verified_receipt(nid)['answer'] == 'DENY'


def test_untrusted_actor_rejected(tmp_path):
    adapter, tel, nid = _delivered(tmp_path)
    assert tel.reply(nid, '999', 'APPROVE ' + DIGEST) is False
    assert adapter.reply_outcome(nid) is None
    assert NativeReplyVerifier(adapter).verified_receipt(nid) is None
    # The one shot was not consumed: the trusted actor can still reply once.
    assert tel.reply(nid, '77', 'APPROVE ' + DIGEST) is True


def test_reply_to_unknown_request_rejected(tmp_path):
    adapter, tel, _ = _delivered(tmp_path)
    assert tel.reply('n-nonexistent', '77', 'APPROVE ' + DIGEST) is False


def test_expired_reply_rejected(tmp_path):
    tel = FakeTelegram()
    factory = make_factory(telegram=tel, use_telegram=True)
    adapter = NativeNotifyAdapter(factory, tmp_path / 'native.db', gate='enabled')
    tel.register(None, on_reply=adapter.on_reply)
    result = adapter.enqueue({'body': APPROVAL_BODY}, expires_at=time.time() - 5)
    assert tel.reply(result['id'], '77', 'APPROVE ' + DIGEST) is False
    assert adapter.reply_outcome(result['id']) is None
    assert NativeReplyVerifier(adapter).verified_receipt(result['id']) is None


def test_reply_to_held_request_rejected(tmp_path):
    tel = FakeTelegram()
    factory, adapter = _adapter(tmp_path, telegram=tel, use_telegram=True, gate='hold')
    result = adapter.enqueue({'body': APPROVAL_BODY})
    assert tel.reply(result['id'], '77', 'APPROVE ' + DIGEST) is False
    assert adapter.reply_outcome(result['id']) is None


def test_verifier_fails_closed_without_digest(tmp_path):
    adapter, tel, nid = _delivered(tmp_path, body='just a note')
    assert tel.reply(nid, '77', 'APPROVE ' + DIGEST) is True
    # No APPROVE digest in the body and no mapping: fail closed.
    assert NativeReplyVerifier(adapter).verified_receipt(nid) is None
    mapped = NativeReplyVerifier(adapter, decision_digests={nid: DIGEST})
    assert mapped.verified_receipt(nid)['decision_sha256'] == DIGEST


# -----------------------------------------------------------------------
# Full path through the public entrypoint: coordinate() + native adapter
# -----------------------------------------------------------------------

NOTE = {'kind': 'create_note', 'target': 'sandbox', 'text': 'test'}


def approval_plan():
    decision = dict(kind='approval', event_id='gmail:fixture@example.test:msg-1',
                    title='Test', body='Why?', action=NOTE.copy())
    return {'decisions': [decision]}


@pytest.fixture
def env(collected, tmp_path, monkeypatch):  # noqa: F811
    store, directory, _, _ = collected
    manager = ArtifactManager(SimpleNamespace(artifacts_dir=directory, max_json_size=0), read_only=True)
    monkeypatch.delenv('HERMES_SESSION_ID', raising=False)
    return store, manager, tmp_path


def test_e2e_hold_default_never_sends(env):
    store, manager, tmp_path = env
    tel = FakeTelegram()
    bot = FakeBotChat(authorized=True)
    factory, adapter = _adapter(tmp_path, telegram=tel, bot_chat=bot, use_telegram=True, gate='hold')
    result = coordinate(store, manager, 'r', adapter, approval_plan(),
                        fixture_verifier=NativeReplyVerifier(adapter),
                        execute=lambda *args: pytest.fail('forbidden'))
    assert result['status'] == 'pending'
    nid = result['items'][0]['notification_id']
    assert adapter.status(nid)['status'] == 'pending'
    assert len(tel._sent) == 0 and len(bot._sent) == 0
    assert store.get_checkpoint('hour') == 60


def test_e2e_telegram_approve_commits(env):
    store, manager, tmp_path = env
    tel = FakeTelegram(owner_id='77', message_id='12', chat_id='-7')
    bot = FakeBotChat(authorized=True)
    factory, adapter = _adapter(tmp_path, telegram=tel, bot_chat=bot, use_telegram=True)
    verifier = NativeReplyVerifier(adapter)
    calls = []

    def execute(action, key):
        calls.append((action, key))
        return {'status': 'completed', 'result': {'note_id': 1}}

    first = coordinate(store, manager, 'r', adapter, approval_plan(),
                       fixture_verifier=verifier, execute=execute)
    assert first['status'] == 'waiting_reply'
    nid = first['items'][0]['notification_id']
    expected_digest = digest(approval_plan()['decisions'][0])
    assert len(tel._sent) == 1 and len(bot._sent) == 0
    assert ('APPROVE ' + expected_digest) in tel._sent[0][0]
    assert tel._sent[0][1] == nid  # one-time correlation id travels with the message

    # Owner replies through the channel's verified hook.
    assert tel.reply(nid, '77', 'APPROVE ' + expected_digest) is True

    second = coordinate(store, manager, 'r', adapter, fixture_verifier=verifier, execute=execute)
    assert second['status'] == 'committed'
    assert second['items'][0]['status'] == 'completed'
    assert second['items'][0]['result'] == {'note_id': 1}
    assert len(calls) == 1 and calls[0][0] == NOTE
    assert store.get_checkpoint('hour') == 120
    assert adapter.reply_outcome(nid) == 'approved'


def test_e2e_telegram_deny_not_committed(env):
    store, manager, tmp_path = env
    tel = FakeTelegram(owner_id='77')
    factory, adapter = _adapter(tmp_path, telegram=tel, use_telegram=True)
    verifier = NativeReplyVerifier(adapter)

    first = coordinate(store, manager, 'r', adapter, approval_plan(), fixture_verifier=verifier)
    nid = first['items'][0]['notification_id']
    assert first['status'] == 'waiting_reply'
    assert tel.reply(nid, '77', 'DENY') is True

    second = coordinate(store, manager, 'r', adapter, fixture_verifier=verifier,
                        execute=lambda *args: pytest.fail('forbidden'))
    assert second['items'][0]['status'] == 'denied'
    assert store.get_checkpoint('hour') == 120


def test_e2e_wrong_actor_reply_leaves_request_waiting(env):
    store, manager, tmp_path = env
    tel = FakeTelegram(owner_id='77')
    factory, adapter = _adapter(tmp_path, telegram=tel, use_telegram=True)
    verifier = NativeReplyVerifier(adapter)
    expected_digest = digest(approval_plan()['decisions'][0])

    first = coordinate(store, manager, 'r', adapter, approval_plan(), fixture_verifier=verifier)
    nid = first['items'][0]['notification_id']
    assert tel.reply(nid, '1234', 'APPROVE ' + expected_digest) is False  # untrusted actor
    second = coordinate(store, manager, 'r', adapter, fixture_verifier=verifier,
                        execute=lambda *args: pytest.fail('forbidden'))
    assert second['items'][0]['status'] == 'waiting_reply'
    assert store.get_checkpoint('hour') == 60


def test_e2e_bot_chat_push_cannot_approve_even_with_actor(env):
    store, manager, tmp_path = env
    bot = FakeBotChat(authorized=True, actor_id='77', message_id='55', chat_id='bot-chat-7')
    factory, adapter = _adapter(tmp_path, bot_chat=bot)
    verifier = NativeReplyVerifier(adapter)
    with pytest.raises(ValueError, match='reconciliation'):
        coordinate(store, manager, 'r', adapter, approval_plan(), fixture_verifier=verifier)
    assert not bot._sent
    assert store.get_checkpoint('hour') == 60


def test_bot_actor_cannot_claim_legacy_notice(tmp_path):
    bot = FakeBotChat(authorized=True, actor_id='77', message_id='55', chat_id='bot-chat-7')
    _, adapter = _adapter(tmp_path, bot_chat=bot)
    nid = adapter.enqueue({'body': APPROVAL_BODY})['id']
    assert not bot.reply(nid, '77', 'APPROVE ' + DIGEST)
    assert adapter.reply_outcome(nid) is None
    assert NativeReplyVerifier(adapter).verified_receipt(nid) is None


def test_e2e_unknown_blocks_without_retry(env):
    store, manager, tmp_path = env
    tel = FakeTelegram(send_status='unknown')
    bot = FakeBotChat(authorized=True)
    factory, adapter = _adapter(tmp_path, telegram=tel, bot_chat=bot, use_telegram=True)

    with pytest.raises(ValueError, match='reconciliation'):
        coordinate(store, manager, 'r', adapter, approval_plan(),
                   fixture_verifier=NativeReplyVerifier(adapter))
    assert len(tel._sent) == 1 and len(bot._sent) == 0  # no cross-channel fallback
    assert factory.blocked is True
    # A second poll does not enqueue again; the pending claim blocks it.
    with pytest.raises(ValueError, match='reconciliation'):
        coordinate(store, manager, 'r', adapter, approval_plan())
    assert len(tel._sent) == 1 and len(bot._sent) == 0
    assert store.get_checkpoint('hour') == 60


def test_e2e_bot_chat_without_auth_cannot_authorize(env):
    store, manager, tmp_path = env
    bot = FakeBotChat(authorized=False)
    factory, adapter = _adapter(tmp_path, telegram=None, bot_chat=bot, use_telegram=False)
    verifier = NativeReplyVerifier(adapter)

    # No trusted authorization in Bot Chat: the stock push is not available
    # for approval requests, the enqueue is uncertain and blocks.  Nothing
    # is retried and no permission can be derived.
    with pytest.raises(ValueError, match='reconciliation'):
        coordinate(store, manager, 'r', adapter, approval_plan(), fixture_verifier=verifier)
    assert not bot._sent  # No approval prompt on an unauthenticated route.
    assert factory.blocked is False
    assert store.get_checkpoint('hour') == 60

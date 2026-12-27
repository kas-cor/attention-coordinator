"""Profile-bound Telegram channel using the running stock Hermes gateway."""
from __future__ import annotations

import asyncio
import sqlite3
from contextlib import closing
from dataclasses import dataclass
import re
import threading
import time
from typing import Any, Callable, Optional

OnReplyCallback = Callable[[str, str, str, str, str, str], bool]


def _id(value):
    if type(value) in (int, str) and re.fullmatch(r'[1-9][0-9]{0,18}', str(value)):
        return str(value)
    return None


@dataclass(frozen=True, slots=True)
class _SentRecord:
    message_id: str
    chat_id: str
    bot_id: str


@dataclass(frozen=True, slots=True)
class _Anchor:
    request_id: str
    parent_id: str
    profile: str | None
    thread_id: str | None
    text: str
    deadline: float


class TelegramChannel:
    name = 'telegram'

    def __init__(self, *, profile: str, owner_user_id: str, chat_id: str,
                 runner=None, adapter=None, on_reply: Optional[OnReplyCallback] = None):
        if not isinstance(profile, str) or not profile or profile.strip() != profile:
            raise ValueError('profile is required')
        if not isinstance(owner_user_id, str) or not _id(owner_user_id):
            raise ValueError('numeric owner_user_id required')
        if not isinstance(chat_id, str) or not re.fullmatch(r'-?[1-9][0-9]{0,18}', chat_id):
            raise ValueError('numeric chat_id required')
        self._profile = profile
        self._owner_user_id = owner_user_id
        self._chat_id = chat_id
        self._runner = runner
        self._adapter = adapter
        self._on_reply = on_reply
        self._anchors = {}
        self._sent = {}
        self._sent_by_message_id = {}
        self._lock = threading.Lock()
        self._db_path = None

    def bind_storage(self, db_path):
        # Only sent parents survive restart. Never restore pre-admission observations.
        self._db_path = db_path
        with closing(sqlite3.connect(db_path)) as db:
            db.execute('CREATE TABLE IF NOT EXISTS telegram_parents ('
                       'profile TEXT, owner TEXT, chat TEXT, request TEXT, message TEXT, bot TEXT, '
                       'PRIMARY KEY(profile,owner,chat,request), UNIQUE(profile,owner,chat,message))')
            for request, message, bot in db.execute(
                    'SELECT request,message,bot FROM telegram_parents WHERE profile=? AND owner=? AND chat=?',
                    (self.profile, self.owner_user_id, self.chat_id)):
                self._sent[request] = _SentRecord(message, self.chat_id, bot)
                self._sent_by_message_id[message] = request

    @property
    def profile(self):
        return self._profile

    @property
    def owner_user_id(self):
        return self._owner_user_id

    @property
    def chat_id(self):
        return self._chat_id

    def trusted_actor(self):
        return self.owner_user_id

    def _transport(self):
        """Never substitute the primary profile's bot for a missing route."""
        try:
            runner = self._runner
            if self._adapter is None:
                if runner is None:
                    from gateway.run import _gateway_runner_ref
                    runner = _gateway_runner_ref()
                if runner is None:
                    return None
                from gateway.config import Platform
                adapter = runner._authorization_adapter(Platform.TELEGRAM, self.profile)
                if adapter is None or runner._shared_bot_target_allowed(
                        Platform.TELEGRAM, self.profile, self.chat_id, None) is not True:
                    return None
            else:
                adapter = self._adapter  # explicit, trusted test transport
            loop = None
            if runner is not None:
                loop = runner._gateway_loop
                if loop is None or not loop.is_running() or loop.is_closed():
                    return None
            if adapter.is_connected is not True or not callable(adapter.send):
                return None
            bot_id = _id(adapter._bot.id)
            if bot_id:
                return runner, loop, adapter, bot_id
        except Exception:
            return None

    def is_connected(self):
        return self._transport() is not None

    def _receipt(self, status, message_id=None):
        return dict(status=status, message_id=message_id, chat_id=self.chat_id)

    async def send(self, text: str, request_id: str) -> dict:
        with self._lock:
            if request_id in self._sent:
                return self._receipt('unknown')
        target = self._transport()
        if target is None:
            return self._receipt('unavailable')
        _, loop, adapter, bot_id = target
        try:
            if loop is None or loop is asyncio.get_running_loop():
                result = await adapter.send(chat_id=self.chat_id, content=text)
            else:
                # The sync router uses asyncio.run in a worker. PTB belongs to the gateway.
                coro = adapter.send(chat_id=self.chat_id, content=text)
                try:
                    pending = asyncio.run_coroutine_threadsafe(coro, loop)
                except Exception:
                    coro.close()
                    raise
                result = await asyncio.wait_for(asyncio.wrap_future(pending), timeout=60)
            message_id = _id(result.message_id)
            raw = getattr(result, 'raw_response', None)
            if (result.success is not True or not message_id or
                    (isinstance(raw, dict) and raw.get('partial_overflow'))):
                return self._receipt('unknown')
        except (Exception, asyncio.CancelledError):
            return self._receipt('unknown')
        with self._lock:
            if message_id in self._sent_by_message_id or request_id in self._sent:
                return self._receipt('unknown')
            if self._db_path is not None:
                with closing(sqlite3.connect(self._db_path)) as db, db:
                    db.execute('INSERT INTO telegram_parents VALUES (?,?,?,?,?,?)',
                               (self.profile, self.owner_user_id, self.chat_id, request_id, message_id, bot_id))
            self._sent[request_id] = _SentRecord(message_id, self.chat_id, bot_id)
            self._sent_by_message_id[message_id] = request_id
        return self._receipt('delivered', message_id)

    def status(self, request_id: str):
        with self._lock:
            record = self._sent.get(request_id)
        return self._receipt('delivered', record.message_id) if record else None

    def correlation_identity(self):
        return self.profile, f'telegram:{self.owner_user_id}'

    def register(self, ctx: Any, on_reply: Optional[OnReplyCallback] = None):
        if on_reply is not None:
            self._on_reply = on_reply
        if not callable(self._on_reply):
            raise ValueError('synchronous on_reply callback required')
        ctx.register_hook('pre_gateway_dispatch', self._on_pre_dispatch)
        ctx.register_hook('post_gateway_admission', self._on_post_admission)

    def _on_pre_dispatch(self, event, gateway=None, **_):
        # Before authorization: never consume or call on_reply here. A later edit
        # or malformed event with the same ID must not inherit this observation.
        mid = _id(getattr(event, 'message_id', None))
        source = getattr(event, 'source', None)
        if (not mid or getattr(source, 'chat_id', None) != self.chat_id
                or getattr(getattr(source, 'platform', None), 'value', None) != self.name):
            return
        with self._lock:
            self._anchors.pop(mid, None)
        try:
            anchor = self._verify_event(event, gateway, mid)
        except (AttributeError, TypeError, ValueError):
            return
        if anchor:
            with self._lock:
                if len(self._anchors) >= 256:
                    self._anchors.pop(next(iter(self._anchors)))
                self._anchors[mid] = anchor

    def _verify_event(self, event, gateway, mid):
        source = event.source
        if (source.user_id != self.owner_user_id or source.is_bot is not False
                or source.message_id != mid or event.internal is not False
                or getattr(source, 'profile_route_rejected', False)):
            return
        parent_id = _id(event.reply_to_message_id)
        if not parent_id or mid == parent_id:
            return
        with self._lock:
            request_id = self._sent_by_message_id.get(parent_id)
            record = self._sent.get(request_id)
        if not record:
            return
        target = self._transport()
        if target is None:
            return
        runner, _, adapter, bot_id = target
        if (runner is not gateway or source._transport_adapter_ref() is not adapter
                or bot_id != record.bot_id):
            return
        profile = source.profile
        if profile is None:
            profile = getattr(runner, '_primary_profile_name', None)
        if profile != self.profile:
            return
        # TelegramAdapter._build_message_event leaves reply_to_is_own_message
        # false. Inspect the actual PTB message, not quoted or rewritten text.
        raw = event.raw_message
        parent = raw.reply_to_message
        if (raw.from_user.is_bot is not False or _id(raw.from_user.id) != self.owner_user_id
                or raw.sender_chat is not None or raw.forward_origin is not None
                or raw.edit_date is not None or getattr(raw, 'via_bot', None) is not None
                or getattr(raw, 'sender_business_bot', None) is not None
                or str(raw.chat.id) != self.chat_id or _id(raw.message_id) != mid
                or not isinstance(raw.text, str) or not raw.text.strip() or raw.text != event.text
                or parent.sender_chat is not None or parent.from_user.is_bot is not True
                or _id(parent.from_user.id) != bot_id or str(parent.chat.id) != self.chat_id
                or _id(parent.message_id) != parent_id):
            return
        return _Anchor(request_id, parent_id, source.profile, source.thread_id,
                       raw.text, time.monotonic() + 60)

    def _on_post_admission(self, source, platform, message_id, text, **_):
        if (platform != self.name or not isinstance(source, dict)
                or source.get('platform') != self.name or source.get('chat_id') != self.chat_id):
            return None
        mid = _id(message_id)
        with self._lock:
            anchor = self._anchors.pop(mid, None)
        if (not anchor or time.monotonic() >= anchor.deadline
                or source.get('message_id') != mid
                or source.get('user_id') != self.owner_user_id or source.get('is_bot', False) is not False
                or source.get('profile') != anchor.profile or source.get('thread_id') != anchor.thread_id
                or text != anchor.text):
            return None
        claimed = self._on_reply(request_id=anchor.request_id, actor_id=self.owner_user_id,
                                 chat_id=self.chat_id, parent_id=anchor.parent_id,
                                 message_id=mid, text=anchor.text)
        if claimed is True:
            return {'action': 'handled'}
        return None

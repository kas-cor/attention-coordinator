"""Informational Bot Chat notices. Neither a gateway receipt nor a push is a reply."""
from __future__ import annotations

import asyncio
import sqlite3
from contextlib import closing
from pathlib import Path
import hashlib
import logging
from threading import Lock

logger = logging.getLogger(__name__)


class BotChatChannel:
    name = 'bot_chat'

    def __init__(self, profile: str, *, mobile_push: bool = False):
        if not isinstance(profile, str) or not profile.strip() or profile != profile.strip():
            raise ValueError('profile is required')
        if not isinstance(mobile_push, bool):
            raise ValueError('mobile_push must be boolean')
        self.profile = profile
        self.chat_id = f'bot-chat:{profile}'
        self._mobile_push = mobile_push
        self._lock = Lock()
        self._sent = {}
        self._db_path = None
        self._admissions = {}

    def bind_storage(self, db_path):
        self._db_path = db_path
        with closing(sqlite3.connect(db_path)) as db:
            db.execute('CREATE TABLE IF NOT EXISTS bot_pending ('
                       'profile TEXT, request TEXT, home TEXT, body TEXT, session TEXT, admission TEXT, '
                       'PRIMARY KEY(profile,request))')
            for request, home, body, session, admission in db.execute(
                    'SELECT request,home,body,session,admission FROM bot_pending WHERE profile=?',
                    (self.profile,)):
                key = hashlib.sha256(f'{self.profile}|{request}'.encode()).hexdigest()
                self._admissions[request] = admission
                self._sent[request] = Path(home), key, body, dict(
                    status='queued', message_id='bot:' + key, chat_id=session)

    def is_authorized(self):
        return False

    def trusted_actor(self):
        return None

    def register(self, ctx, on_reply=None):
        # Session lifecycle events cannot authenticate a person or bind their answer.
        pass

    def correlation_identity(self):
        return self.profile, f'bot_chat:{self.profile}'

    def _empty(self, status):
        return {'status': status, 'message_id': None, 'chat_id': self.chat_id}

    def _project(self, record, home, key, text):
        if (not isinstance(record, dict) or record.get('delivery_id') != key
                or record.get('profile_home') != str(home) or record.get('message') != text
                or record.get('notification_category', 'result') != 'result'
                or not isinstance(record.get('session_id'), str) or not record['session_id'].strip()
                or not record.get('admission_id')):
            return self._empty('unknown')
        state = record.get('status')
        if state not in ('settled', 'queued', 'claimed', 'canonical'):
            return self._empty('unknown')
        # Use the gateway request identity, never invent a Telegram parent ID.
        return {'status': 'delivered' if state == 'settled' else 'queued',
                'message_id': 'bot:' + key, 'chat_id': record['session_id']}

    def _send(self, text, request_id):
        key = hashlib.sha256(f'{self.profile}|{request_id}'.encode()).hexdigest()
        with self._lock:
            if request_id in self._sent:
                _, _, original, result = self._sent[request_id]
                return (result.copy() if original == text else self._empty('unknown')), False
            try:
                from bots import live_delivery
                from hermes_cli.profiles import get_profile_dir
                home = get_profile_dir(self.profile).resolve()
            except Exception:
                return self._empty('unavailable'), False
            try:
                receipt = live_delivery.read_delivery_result(home, key)
            except Exception:
                # Cannot exclude a previous admission under this key.
                return self._empty('unknown'), False
            fresh = receipt is None
            if fresh:
                try:
                    owner = live_delivery.find_canonical_live_owner(home)
                except Exception:
                    owner = None
                if owner is None:
                    return self._empty('unavailable'), False
                try:
                    receipt = live_delivery.deliver_to_live_owner(
                        home, owner, text, delivery_id=key, presentation='notice')
                except live_delivery.PreDialError:
                    return self._empty('unavailable'), False
                except Exception:
                    receipt = None
            result = self._project(receipt, home, key, text)
            if result['status'] == 'queued':
                self._admissions[request_id] = receipt['admission_id']
                if self._db_path is not None:
                    with closing(sqlite3.connect(self._db_path)) as db, db:
                        db.execute('INSERT INTO bot_pending VALUES (?,?,?,?,?,?)',
                                   (self.profile, request_id, str(home), text,
                                    result['chat_id'], receipt['admission_id']))
            self._sent[request_id] = home, key, text, result
            return result.copy(), fresh

    async def send(self, text: str, request_id: str) -> dict:
        # Discovery, mailbox locking and the authority RPC are synchronous.
        result, fresh = await asyncio.to_thread(self._send, text, request_id)
        if self._mobile_push and fresh and result['status'] in ('queued', 'delivered'):
            await self._push(result['chat_id'], text)
        return result

    async def _push(self, session_id, text):
        try:
            from hermes_cli.profiles import profile_matches_home
            from gateway.config import Platform, load_gateway_config
            from gateway.platform_registry import platform_registry

            # The registry and connector configuration belong to the active home.
            if not profile_matches_home(self.profile):
                return
            entry = platform_registry.get('push')
            if entry is None or not callable(entry.standalone_sender_fn):
                return
            config = load_gateway_config().platforms.get(Platform('push'))
            if config is None or not config.enabled:
                return
            response = await entry.standalone_sender_fn(config, session_id, text)
            if isinstance(response, dict) and response.get('success') is True:
                return
        except Exception:
            pass  # Never log a connector error containing relay settings or content.
        logger.warning('Companion push not confirmed; keeping Bot Chat receipt')

    def status(self, request_id: str) -> dict | None:
        with self._lock:
            if request_id not in self._sent:
                return None
            home, key, text, result = self._sent[request_id]
            if result['status'] == 'queued':
                try:
                    from bots.live_delivery import read_delivery_result
                    from hermes_cli.profiles import get_profile_dir
                    if get_profile_dir(self.profile).resolve() != home:
                        return self._empty('unknown')
                    record = read_delivery_result(home, key)
                except Exception:
                    record = None
                if record is not None:
                    if (not isinstance(record, dict) or record.get('session_id') != result['chat_id']
                            or record.get('admission_id') != self._admissions.get(request_id)):
                        return self._empty('unknown')
                    result = self._project(record, home, key, text)
                    self._sent[request_id] = home, key, text, result
            return result.copy()

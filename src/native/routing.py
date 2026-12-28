"""Native notification adapter: no Unified Notify CLI in the path.

The adapter plugs into ``src/coordinator.py`` through the same duck-typed
surface the legacy ``UnifiedNotifyAdapter`` exposes:

    adapter.correlation_identity() -> (profile, queue)
    adapter.enqueue(payload) -> {'id', 'status', 'inserted'}
    adapter.status(notification_id) -> {'id', 'origin_profile', 'status', ...}

and, for owner replies, a verifier object with

    verifier.verified_receipt(notification_id) -> receipt dict | None

``NativeReplyVerifier`` implements that surface over the adapter's reply
store.  The coordinator's own exact-match test against the decision digest
remains the only place where a permission is derived; everything stored
here is data.

Gates
-----
The adapter starts in ``hold``: ``enqueue`` records the notification as
held and never touches a transport.  Only ``gate='enabled'`` (constructor or
``set_gate``) allows a send attempt.  This mirrors the default-HOLD policy
of the rest of the system.

Routes
------
The ``ChannelFactory`` selects Telegram when it is connected and a
recipient is configured, otherwise Bot Chat (stock mobile push).  A send
that reports ``unavailable`` may fall back once to the alternate channel
*before* any attempt is made.  A send that reports ``unknown`` (or raises)
is a hard block: no fallback, no retry, and every later attempt is
refused until an operator reconciles.  ``queued`` and ``delivered`` are
both successful enqueues; only ``delivered`` carries transport ids.

Replies
-------
``on_reply(request_id, actor_id, chat_id, parent_id, message_id, text)``
is called synchronously by the channel's verified hook.  It accepts
exactly one reply per one-time ``request_id`` while the delivery is
``delivered`` and not expired, and only from the trusted actor
recorded at send time (when the channel exposes one).  A repeat, a late
reply, or a reply to an unknown/held request returns ``False`` and is not
stored.  Stored text is never parsed as instructions: the coordinator
compares the exact ``APPROVE <digest>`` string.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
import secrets
import sqlite3
import time

GATE_HOLD = 'hold'
GATE_ENABLED = 'enabled'
GATES = (GATE_HOLD, GATE_ENABLED)

SEND_STATUSES = ('delivered', 'unknown', 'unavailable', 'queued')
COMPLETE_STATUSES = ('delivered',)
MAX_REPLY_CHARS = 8000
MAX_CHAT_ID_CHARS = 64

_APPROVE_DIGEST = re.compile(r'APPROVE ([0-9a-fA-F]{64})')


def _positive_int(value):
    try:
        number = int(str(value).strip())
    except (TypeError, ValueError):
        return None
    return number if number > 0 and str(number) == str(value).strip() else None


def _classify(text: str) -> str:
    """Informational label only: the coordinator decides permissions."""
    head = text.strip().upper()
    if head.startswith('APPROVE'):
        return 'approved'
    if head.startswith('DENY'):
        return 'denied'
    if head.startswith('CLARIFY'):
        return 'clarified'
    return 'answered'


class NativeNotifyAdapter:
    """Duck-typed replacement for ``UnifiedNotifyAdapter`` on the native path."""

    def __init__(self, factory, db_path, *, profile: str = 'isolated',
                 queue: str = 'native', gate: str = GATE_HOLD):
        if gate not in GATES:
            raise ValueError('gate must be one of %r' % (GATES,))
        if not isinstance(profile, str) or not profile:
            raise ValueError('profile is required')
        if not isinstance(queue, str) or not queue:
            raise ValueError('queue is required')
        self._factory = factory
        self._db_path = str(db_path)
        self._profile = profile
        self._queue = queue
        # Profile registration may precede gateway connection. Select on use.
        self._connect_db()
        self._set_default_gate(gate)
        with self._connect() as db:
            if db.execute("SELECT 1 FROM native_delivery WHERE status='unknown' LIMIT 1").fetchone():
                factory.hard_block()

    # -- storage ---------------------------------------------------------

    def _connect(self):
        conn = sqlite3.connect(self._db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _connect_db(self):
        with self._connect() as conn:
            conn.execute('''CREATE TABLE IF NOT EXISTS native_delivery (
                notification_id TEXT PRIMARY KEY,
                channel TEXT NOT NULL,
                status TEXT NOT NULL,
                message_id TEXT,
                chat_id TEXT,
                actor_ref TEXT,
                body TEXT NOT NULL DEFAULT '',
                expires_at REAL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL)''')
            conn.execute('''CREATE TABLE IF NOT EXISTS native_reply (
                notification_id TEXT PRIMARY KEY,
                actor_id TEXT NOT NULL,
                chat_id TEXT,
                parent_id TEXT,
                message_id TEXT,
                text TEXT NOT NULL,
                outcome TEXT NOT NULL,
                received_at REAL NOT NULL)''')
            conn.execute('''CREATE TABLE IF NOT EXISTS native_gate (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL)''')

    def _set_default_gate(self, gate: str):
        with self._connect() as conn:
            row = conn.execute("SELECT value FROM native_gate WHERE key='gate'").fetchone()
            if row is None:
                conn.execute("INSERT INTO native_gate (key, value) VALUES ('gate', ?)", (gate,))

    # -- gate ------------------------------------------------------------

    def gate(self) -> str:
        with self._connect() as conn:
            row = conn.execute("SELECT value FROM native_gate WHERE key='gate'").fetchone()
        value = row['value'] if row else GATE_HOLD
        return value if value in GATES else GATE_HOLD

    def set_gate(self, gate: str) -> None:
        if gate not in GATES:
            raise ValueError('gate must be one of %r' % (GATES,))
        with self._connect() as conn:
            conn.execute("INSERT INTO native_gate (key, value) VALUES ('gate', ?) "
                         "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (gate,))

    # -- coordinator surface --------------------------------------------

    def correlation_identity(self):
        return (self._profile, self._queue)

    @staticmethod
    def _trusted_ref(channel):
        if getattr(channel, 'name', None) != 'telegram':
            return None
        fn = getattr(channel, 'trusted_actor', None)
        if not callable(fn):
            return None
        try:
            ref = fn()
        except Exception:
            return None
        return ref if isinstance(ref, str) and ref else None

    @staticmethod
    def _normalise_send(result):
        if not isinstance(result, dict):
            return {'status': 'unknown', 'message_id': '', 'chat_id': ''}
        status = result.get('status')
        if status not in SEND_STATUSES:
            status = 'unknown'
        return {
            'status': status,
            'message_id': '' if result.get('message_id') is None else str(result.get('message_id')),
            'chat_id': '' if result.get('chat_id') is None else str(result.get('chat_id')),
        }

    def _call_send(self, channel, body, request_id):
        try:
            result = asyncio.run(channel.send(body, request_id))
        except Exception:
            return {'status': 'unknown', 'message_id': '', 'chat_id': ''}
        return self._normalise_send(result)

    def _attempt(self, channel, body, request_id, needs_owner=False):
        """Send once; allow one pre-attempt fallback on ``unavailable``."""
        if needs_owner and not self._trusted_ref(channel):
            return self._normalise_send({'status': 'unavailable'}), channel
        result = self._call_send(channel, body, request_id)
        used = channel
        if result['status'] == 'unavailable':
            alternate = getattr(self._factory, 'alternate', None)
            if (alternate is not None and alternate is not channel
                    and (not needs_owner or self._trusted_ref(alternate))):
                result = self._call_send(alternate, body, request_id)
                used = alternate
        return result, used

    def _store_delivery(self, notification_id, channel, status, message_id,
                        chat_id, body, expires_at, actor_ref=None):
        now = time.time()
        channel_name = getattr(channel, 'name', None) or type(channel).__name__ if channel else ''
        with self._connect() as conn:
            conn.execute(
                'INSERT INTO native_delivery (notification_id, channel, status, message_id, '
                'chat_id, actor_ref, body, expires_at, created_at, updated_at) '
                'VALUES (?,?,?,?,?,?,?,?,?,?)',
                (notification_id, channel_name, status, message_id, chat_id,
                 actor_ref, body, expires_at, now, now))

    def enqueue(self, payload, *, expires_at=None):
        if not isinstance(payload, dict):
            raise ValueError('payload must be a dict')
        body = payload.get('body', '')
        if not isinstance(body, str):
            body = str(body)
        if payload.get('title'):
            body = str(payload['title']) + '\n\n' + body
        notification_id = 'n-' + secrets.token_hex(16)

        if self.gate() == GATE_HOLD:
            self._store_delivery(notification_id, self._factory.route, 'hold',
                                 None, None, body, expires_at)
            return {'id': notification_id, 'status': 'pending', 'inserted': True}

        if getattr(self._factory, 'blocked', False):
            # Route already hard-blocked by an earlier unknown outcome: do not
            # touch any transport.
            return {'id': notification_id, 'status': 'unknown', 'inserted': False}

        channel = self._factory.for_request()
        result, used = self._attempt(channel, body, notification_id, payload.get('category') == 'needs_owner')
        status = result['status']

        if status == 'unavailable':
            self._store_delivery(notification_id, used, 'unavailable',
                                 None, None, body, expires_at)
            return {'id': notification_id, 'status': 'unavailable', 'inserted': False}

        if status == 'unknown':
            self._factory.hard_block()
            self._store_delivery(notification_id, used, 'unknown',
                                 None, None, body, expires_at)
            return {'id': notification_id, 'status': 'unknown', 'inserted': False}

        actor_ref = self._trusted_ref(used)
        self._store_delivery(notification_id, used, status,
                             result['message_id'] or None, result['chat_id'] or None,
                             body, expires_at, actor_ref)
        envelope = 'pending' if status == 'delivered' else 'enqueued'
        return {'id': notification_id, 'status': envelope, 'inserted': True}

    def durable_notice(self, nid):
        import hashlib
        key = hashlib.sha256(f'{self._profile}|{nid}'.encode()).hexdigest()
        with self._connect() as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='bot_pending' AND type='table'").fetchone():
                return False
            return bool(db.execute("""SELECT 1 FROM native_delivery d JOIN bot_pending b
                ON d.notification_id=b.request AND b.session=d.chat_id AND b.body=d.body
                WHERE d.status='queued' AND d.channel='bot_chat' AND d.message_id=?
                AND b.profile=? AND b.request=? AND length(b.admission)>0""",
                ('bot:'+key,self._profile,nid)).fetchone())

    def reconcile_pending(self):
        with self._connect() as db:
            ids = db.execute("SELECT notification_id FROM native_delivery WHERE channel='bot_chat' AND status='queued'").fetchall()
        for row in ids:
            self.status(row[0])

    def status(self, notification_id):
        row = None
        with self._connect() as conn:
            row = conn.execute('SELECT * FROM native_delivery WHERE notification_id=?',
                               (notification_id,)).fetchone()
        if row is None:
            return {'id': notification_id, 'status': 'unknown',
                    'origin_profile': self._profile}
        status = row['status']
        if row['channel'] == 'bot_chat' and str(row['message_id']).startswith('bot:'):
            if status == 'queued' and self.gate() == GATE_ENABLED:
                channel = self._factory._bot_chat
                receipt = channel.status(notification_id) if channel else None
                if receipt is not None and receipt['status'] != 'queued':
                    status = ('delivered' if receipt['status'] == 'delivered'
                              and receipt['message_id'] == row['message_id']
                              and receipt['chat_id'] == row['chat_id'] else 'unknown')
                    with self._connect() as db:
                        db.execute("UPDATE native_delivery SET status=?, updated_at=? "
                                   "WHERE notification_id=? AND status='queued'",
                                   (status, time.time(), notification_id))
                    if status == 'unknown':
                        self._factory.hard_block()
            return dict(id=notification_id, origin_profile=self._profile, channel='bot_chat',
                        status='pending' if status == 'queued' else status,
                        session_id=row['chat_id'], delivery_id=row['message_id'])
        if status == 'delivered':
            message_id = _positive_int(row['message_id'])
            chat_id = row['chat_id']
            if (message_id is None or not isinstance(chat_id, str) or not chat_id
                    or len(chat_id) > MAX_CHAT_ID_CHARS):
                return {'id': notification_id, 'status': 'unknown',
                        'origin_profile': self._profile}
            return {'id': notification_id, 'origin_profile': self._profile,
                    'status': 'delivered', 'telegram_chat_id': chat_id,
                    'telegram_message_id': message_id}
        if status in ('hold', 'queued', 'pending'):
            return {'id': notification_id, 'status': 'pending',
                    'origin_profile': self._profile}
        # 'unknown' or 'unavailable': fail closed.
        return {'id': notification_id, 'status': status,
                'origin_profile': self._profile}

    # -- replies ---------------------------------------------------------

    def on_reply(self, request_id, actor_id, chat_id, parent_id, message_id, text):
        """Channel-verified reply hook.  Synchronous; returns True if stored.

        One reply per request, only for a completed delivery, not expired,
        only from the trusted actor recorded at send time when known.
        Nothing here grants a permission: the coordinator compares the exact
        ``APPROVE <digest>`` text itself.
        """
        if not isinstance(request_id, str) or not request_id:
            return False
        if not isinstance(text, str) or not text.strip() or len(text) > MAX_REPLY_CHARS:
            return False
        with self._connect() as conn:
            conn.execute('BEGIN IMMEDIATE')
            if conn.execute("SELECT value FROM native_gate WHERE key='gate'").fetchone()[0] != GATE_ENABLED:
                return False
            row = conn.execute('SELECT * FROM native_delivery WHERE notification_id=?',
                               (request_id,)).fetchone()
            if (row is None or row['channel'] != 'telegram'
                    or row['status'] != 'delivered' or not row['actor_ref']
                    or row['chat_id'] != str(chat_id) or row['message_id'] != str(parent_id)
                    or not message_id):
                return False
            existing = conn.execute('SELECT 1 FROM native_reply WHERE notification_id=?',
                                    (request_id,)).fetchone()
            if existing is not None:
                return False  # one-shot: repeats are never a permission
            if row['expires_at'] is not None and time.time() > row['expires_at']:
                return False  # expiry is not a permission
            if row['actor_ref'] and str(actor_id) != row['actor_ref']:
                return False  # untrusted actor
            conn.execute(
                'INSERT INTO native_reply (notification_id, actor_id, chat_id, '
                'parent_id, message_id, text, outcome, received_at) '
                'VALUES (?,?,?,?,?,?,?,?)',
                (request_id, str(actor_id), str(chat_id), str(parent_id),
                 str(message_id), text, _classify(text), time.time()))
            return True

    def fetch_reply(self, notification_id):
        """Joined delivery+reply view for the verifier; expired/held -> None."""
        with self._connect() as conn:
            row = conn.execute(
                'SELECT d.notification_id, d.channel, d.status AS delivery_status, '
                'd.message_id AS delivery_message_id, d.chat_id AS delivery_chat_id, '
                'd.actor_ref, d.body, d.expires_at, r.actor_id, r.text AS reply_text, '
                'r.outcome, r.received_at, r.message_id AS reply_message_id, '
                'r.chat_id AS reply_chat_id, r.parent_id AS reply_parent '
                'FROM native_delivery d JOIN native_reply r '
                'ON r.notification_id = d.notification_id '
                'WHERE d.notification_id=?', (notification_id,)).fetchone()
        if row is None:
            return None
        if (row['channel'] != 'telegram' or row['delivery_status'] != 'delivered' or not row['actor_ref']
                or row['reply_parent'] != row['delivery_message_id']
                or row['reply_chat_id'] != row['delivery_chat_id']):
            return None
        if row['expires_at'] is not None and time.time() > row['expires_at']:
            return None
        if row['actor_ref'] and str(row['actor_id']) != row['actor_ref']:
            return None
        return dict(row)

    def reply_outcome(self, notification_id):
        with self._connect() as conn:
            row = conn.execute('SELECT outcome FROM native_reply WHERE notification_id=?',
                               (notification_id,)).fetchone()
        return row['outcome'] if row else None

    # -- CLI -------------------------------------------------------------

    def poll(self):
        return {'status': 'HOLD' if self.gate() == GATE_HOLD else 'ENABLED'}


class NativeReplyVerifier:
    """``verified_receipt`` over the native reply store (fail-closed)."""

    def __init__(self, adapter, decision_digests=None):
        self._adapter = adapter
        self._digests = dict(decision_digests or {})
        self._last = None

    # The coordinator reads verifier.owner_id and verifier.chat_id right
    # after verified_receipt() returned a receipt.  Both values come from
    # the receipt that was just checked: the channel-verified actor and the
    # delivery chat.  Nothing is pre-configured, nothing is guessed.
    @property
    def owner_id(self):
        return self._last['sender_id'] if self._last else None

    @property
    def chat_id(self):
        return self._last['telegram_chat_id'] if self._last else None

    @staticmethod
    def _digest_from_body(body):
        matches = _APPROVE_DIGEST.findall(body or '')
        return matches[-1] if matches else None

    def verified_receipt(self, notification_id):
        row = self._adapter.fetch_reply(notification_id)
        if row is None:
            return None
        sender_id = _positive_int(row['actor_id'])
        if sender_id is None:
            return None
        digest_value = self._digests.get(notification_id)
        if digest_value is None:
            digest_value = self._digest_from_body(row['body'])
        if not isinstance(digest_value, str) or not re.fullmatch(r'[0-9a-fA-F]{64}', digest_value):
            return None
        chat_id = row['delivery_chat_id']
        if not isinstance(chat_id, str) or not chat_id or len(chat_id) > MAX_CHAT_ID_CHARS:
            return None
        message_id = _positive_int(row['delivery_message_id'])
        if message_id is None:
            return None
        answer = row['reply_text']
        if not isinstance(answer, str) or not answer.strip() or len(answer) > MAX_REPLY_CHARS:
            return None
        receipt_id = 'nrx-' + hashlib.sha256(
            '|'.join((notification_id, row['actor_id'], answer)).encode()).hexdigest()[:32]
        receipt = {
            'notification_id': notification_id,
            'origin_profile': self._adapter._profile,
            'session': getattr(self._adapter, 'binding_session', os.environ.get('HERMES_SESSION_ID')),
            'telegram_chat_id': chat_id,
            'telegram_message_id': message_id,
            'sender_id': sender_id,
            'is_bot': False,
            'sender_chat': None,
            'receipt_id': receipt_id,
            'answer': answer,
            'decision_sha256': digest_value.lower(),
        }
        self._last = receipt
        return receipt
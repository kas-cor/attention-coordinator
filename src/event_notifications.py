"""Durable notification claims, independent of run/window identity."""
import hashlib
import json
import unicodedata

from src.schema import Event


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def normalized_question(title, body):
    return {'title': ' '.join(unicodedata.normalize('NFKC', title).split()),
            'body': ' '.join(unicodedata.normalize('NFKC', body).split())}


def event_identity(event) -> tuple[str, str, str, int]:
    event = Event.model_validate(event)
    if event.version != 1:
        raise ValueError('unsupported event version')
    message = event.references.message_id
    if not message or not message.strip():
        raise ValueError('missing message identity')
    if event.source == 'gmail':
        mailbox = event.mailbox
        if (not mailbox or not mailbox.strip() or mailbox.strip().lower() == 'me'
                or event.id != f'gmail:{mailbox}:msg-{message}'
                or event.thread_id not in (None, event.references.thread_id)):
            raise ValueError('invalid gmail identity')
        return event.source, mailbox, message, event.version
    if event.source in ('googlecalendar', 'googledrive'):
        if not event.profile_id or event.id != f'{event.source}:{event.profile_id}:{message}':
            raise ValueError('invalid Google identity')
        return event.source, event.profile_id, message, event.version
    profile, session = event.profile_id, event.session_id
    if (not profile or not profile.strip() or not session or not session.strip()
            or event.message_id != message or event.id != f'hermes:{profile}:{session}:{message}'):
        raise ValueError('invalid session identity')
    return event.source, profile, f'{session}:{message}', event.version


def event_key(event, question):
    event = Event.model_validate(event)
    source, origin, _, _ = event_identity(event)
    stable = event.model_dump(include={
        'id': True, 'source': True, 'version': True, 'occurred_at': True,
        'actor': True, 'title': True, 'content': True,
        'references': {'message_id', 'thread_id'},
    })
    return source, origin, digest(stable), digest(normalized_question(question['title'], question['body']))


def identity(adapter):
    """Legacy adapter-based identity function for backward compatibility."""
    try:
        profile, queue = adapter.correlation_identity()
    except (AttributeError, TypeError, ValueError) as exc:
        raise ValueError('notification identity unavailable') from exc
    if not isinstance(profile, str) or not profile or not isinstance(queue, str) or not queue:
        raise ValueError('notification identity unavailable')
    return profile, queue, hashlib.sha256(queue.encode()).hexdigest()


def enqueue_event(store, run_id, artifact_sha256, event, question, payload, adapter, *, verified_enqueue=None):
    key = event_key(event, question)
    _, _, event_hash, question_hash = key
    profile, queue, queue_hash = identity(adapter)
    binding = (profile, queue_hash, event_hash, question_hash)
    source_id = 'event:' + digest(key)
    payload = dict(payload, source_id=source_id)

    with store._conn() as conn:
        conn.execute('BEGIN IMMEDIATE')
        conn.execute('''CREATE TABLE IF NOT EXISTS event_notifications (
            profile TEXT NOT NULL, queue_hash TEXT NOT NULL,
            event_content_digest TEXT NOT NULL, normalized_question_hash TEXT NOT NULL,
            run_id TEXT NOT NULL, artifact_sha256 TEXT NOT NULL,
            status TEXT NOT NULL, notification_id TEXT,
            UNIQUE(profile,queue_hash,event_content_digest,normalized_question_hash))''')
        run = conn.execute('SELECT status,result_sha256 FROM runs WHERE run_id=?', (run_id,)).fetchone()
        if not run or run['status'] != 'collected' or run['result_sha256'] != artifact_sha256:
            raise ValueError('run binding mismatch')
        other_identity = conn.execute('SELECT 1 FROM event_notifications WHERE (run_id=? OR (event_content_digest=? AND normalized_question_hash=?)) AND (profile<>? OR queue_hash<>?) LIMIT 1', (run_id, event_hash, question_hash, profile, queue_hash)).fetchone()
        if other_identity:
            raise ValueError('correlation identity mismatch')
        row = conn.execute('SELECT * FROM event_notifications WHERE profile=? AND queue_hash=? AND event_content_digest=? AND normalized_question_hash=?', binding).fetchone()
        if row:
            same_run = row['run_id'] == run_id
            if same_run and row['artifact_sha256'] != artifact_sha256:
                raise ValueError('run binding mismatch')
            notification_id = row['notification_id']
            if (same_run and row['status'] == 'pending' and notification_id is None
                    and verified_enqueue is not None):
                # Only a trusted, transaction-local proof of the original insert
                # can close the crash gap. Never call enqueue on this path.
                notification_id = verified_enqueue(conn, profile, queue_hash)
                if not isinstance(notification_id, str) or not notification_id.strip():
                    raise ValueError('enqueue outcome uncertain; reconciliation required')
                conn.execute("UPDATE event_notifications SET status='sent', notification_id=? "
                             "WHERE profile=? AND queue_hash=? AND event_content_digest=? "
                             "AND normalized_question_hash=?", (notification_id,) + binding)
            elif row['status'] != 'sent' or not notification_id:
                raise ValueError('enqueue outcome uncertain; reconciliation required')
            return {'status': 'duplicate', 'new_authorization': False,
                    'previous_notification_id': notification_id, 'id': notification_id,
                    'inserted': False, 'same_run': same_run}
        # Legacy reconciliation (additive, fail-closed)
        legacy = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='notify_correlations'").fetchone()
        if legacy and conn.execute('SELECT 1 FROM notify_correlations c WHERE NOT EXISTS (SELECT 1 FROM event_notifications e WHERE e.run_id=c.run_id) LIMIT 1').fetchone():
            raise ValueError('legacy correlation requires reconciliation')
        conn.execute('INSERT INTO event_notifications VALUES (?,?,?,?,?,?,?,NULL)', binding + (run_id, artifact_sha256, 'pending'))
    result = adapter.enqueue(payload)
    if (not isinstance(result, dict) or not isinstance(result.get('id'), str) or not result['id'].strip()
            or result.get('inserted') is not True or result.get('status') not in ('pending', 'enqueued')):
        raise ValueError('enqueue outcome uncertain; reconciliation required')
    if identity(adapter)[:2] != (profile, queue):
        raise ValueError('notification identity changed; outcome uncertain')
    with store._conn() as conn:
        conn.execute('BEGIN IMMEDIATE')
        cur = conn.execute("UPDATE event_notifications SET status='sent',notification_id=? WHERE profile=? AND queue_hash=? AND event_content_digest=? AND normalized_question_hash=? AND run_id=? AND artifact_sha256=? AND status='pending'", (result['id'],) + binding + (run_id, artifact_sha256))
        if cur.rowcount != 1:
            raise ValueError('enqueue correlation conflict')
    return dict(result, new_authorization=False)
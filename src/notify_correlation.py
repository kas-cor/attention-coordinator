"""Durable, conservative correlation for notification enqueue attempts."""
import hashlib
import json
import re


def enqueue_once(store, run_id, artifact_sha256, payload, adapter):
    if not isinstance(run_id, str) or not run_id or not isinstance(artifact_sha256, str) or not re.fullmatch(r'[0-9a-f]{64}', artifact_sha256):
        raise ValueError('invalid run binding')
    payload_hash = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()).hexdigest()
    try:
        profile, queue = adapter.correlation_identity()
    except (AttributeError, TypeError, ValueError) as exc:
        raise ValueError('notification identity unavailable') from exc
    if not isinstance(profile, str) or not profile or not isinstance(queue, str) or not queue:
        raise ValueError('notification identity unavailable')
    queue_hash = hashlib.sha256(queue.encode()).hexdigest()
    with store._conn() as conn:
        conn.execute('BEGIN IMMEDIATE')
        conn.execute('CREATE TABLE IF NOT EXISTS notify_correlations (run_id TEXT PRIMARY KEY, artifact_sha256 TEXT NOT NULL, payload_sha256 TEXT NOT NULL, status TEXT NOT NULL, notification_id TEXT)')
        columns = {row['name'] for row in conn.execute('PRAGMA table_info(notify_correlations)')}
        if 'verified_insert' not in columns:
            conn.execute('ALTER TABLE notify_correlations ADD COLUMN verified_insert INTEGER')
        if 'origin_profile' not in columns:
            conn.execute('ALTER TABLE notify_correlations ADD COLUMN origin_profile TEXT')
        if 'queue_sha256' not in columns:
            conn.execute('ALTER TABLE notify_correlations ADD COLUMN queue_sha256 TEXT')
        run = conn.execute('SELECT status,result_sha256 FROM runs WHERE run_id=?', (run_id,)).fetchone()
        if not run or run['status'] != 'collected' or run['result_sha256'] != artifact_sha256:
            raise ValueError('run binding mismatch')
        row = conn.execute('SELECT * FROM notify_correlations WHERE run_id=?', (run_id,)).fetchone()
        if row:
            if row['origin_profile'] != profile or row['queue_sha256'] != queue_hash:
                raise ValueError('correlation identity mismatch or legacy row')
            if row['artifact_sha256'] != artifact_sha256 or row['payload_sha256'] != payload_hash:
                raise ValueError('correlation mismatch')
            if row['status'] != 'enqueued' or not row['notification_id'] or row['verified_insert'] != 1:
                raise ValueError('enqueue outcome uncertain; legacy reconciliation required')
            return {'id': row['notification_id'], 'status': 'enqueued', 'inserted': False}
        conn.execute("INSERT INTO notify_correlations (run_id,artifact_sha256,payload_sha256,status,notification_id,verified_insert,origin_profile,queue_sha256) VALUES (?,?,?,'uncertain',NULL,NULL,?,?)", (run_id, artifact_sha256, payload_hash, profile, queue_hash))
    result = adapter.enqueue(payload)
    if (not isinstance(result, dict) or not isinstance(result.get('id'), str)
            or not result['id'] or result.get('inserted') is not True or result.get('status') not in ('pending', 'enqueued')):
        # The CLI does not return the stored payload on deduplication. An existing
        # ID is not proof that it refers to the notification we intended to send.
        raise ValueError('enqueue outcome uncertain; reconciliation required')
    if adapter.correlation_identity() != (profile, queue):
        raise ValueError('notification identity changed; outcome uncertain')
    with store._conn() as conn:
        cur = conn.execute("UPDATE notify_correlations SET status='enqueued',notification_id=?,verified_insert=1 WHERE run_id=? AND status='uncertain' AND artifact_sha256=? AND payload_sha256=? AND origin_profile=? AND queue_sha256=?", (result['id'], run_id, artifact_sha256, payload_hash, profile, queue_hash))
        if cur.rowcount != 1:
            raise ValueError('enqueue correlation conflict')
    return result

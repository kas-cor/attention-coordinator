"""Synthetic-only consumer. No production receipt verifier is implemented.

The receipt adapter is a trusted, injected test dependency, not user input or a
proof of live identity. This module provides no CLI and must not be wired to a
production action. Its only action is an SQLite fixture record.
"""
import hashlib
import json
import re
from contextlib import contextmanager

from src.notify_correlation import enqueue_once
from src.event_notifications import enqueue_event, digest, event_key, identity
from src.recovery import finalize_collected_artifact, load_collected_artifact


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False)


class _TransactionStore:
    def __init__(self, conn):
        self.conn = conn

    @contextmanager
    def _conn(self):
        yield self

    def execute(self, sql, parameters=()):
        if sql == 'BEGIN IMMEDIATE':
            return None  # caller already holds the transaction
        return self.conn.execute(sql, parameters)


def _validate(store, manager, analysis):
    if (not isinstance(analysis, dict) or not isinstance(analysis.get('run_id'), str)
            or not analysis['run_id'].strip() or analysis.get('confirmed') is not True
            or not isinstance(analysis.get('artifact_sha256'), str)
            or not re.fullmatch(r'[0-9a-f]{64}', analysis['artifact_sha256'])
            or not isinstance(analysis.get('findings'), list)
            or any(not isinstance(f, dict) for f in analysis['findings'])):
        raise ValueError('invalid analysis')
    run_id = analysis['run_id']
    load_collected_artifact(store, run_id, artifact_manager=manager)
    # Exercise the actual commit guards before any notification; roll everything back.
    with store._conn() as conn:
        conn.execute('BEGIN IMMEDIATE')
        finalize_collected_artifact(_TransactionStore(conn), run_id, analysis['findings'],
                                    artifact_manager=manager, expected_sha256=analysis['artifact_sha256'])
        conn.rollback()


def run_offline(store, manager, analysis, notify_adapter, receipt_adapter=None):
    """Run a test-only flow. An injected fixture verifier is the trust boundary."""
    analysis = json.loads(_canonical(analysis))
    _validate(store, manager, analysis)
    run_id = analysis['run_id']
    analysis_hash = hashlib.sha256(_canonical(analysis).encode()).hexdigest()
    output = load_collected_artifact(store, run_id, artifact_manager=manager)
    if not output.events:
        raise ValueError('offline authorization requires at least one event')
    question = {'title': 'Synthetic decision', 'body': 'Synthetic approval'}
    payload = {'category': 'needs_owner', 'source': 'attention-coordinator',
               'title': question['title'],
               'body': 'Synthetic approval for analysis sha256:' + analysis_hash}
    keys = [event_key(event, question) for event in output.events]
    payload['source_id'] = ('event:' + digest(keys[0]) if len(keys) == 1
                            else 'analysis:' + analysis_hash)
    payload_hash = digest(payload)

    def verified_enqueue(conn, profile, queue_hash):
        # Read only: a missing correlation must never turn a retry into a send.
        table = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                             "AND name='notify_correlations'").fetchone()
        row = table and conn.execute('SELECT * FROM notify_correlations WHERE run_id=?',
                                     (run_id,)).fetchone()
        if (not row or not {'verified_insert', 'origin_profile', 'queue_sha256'} <= set(row.keys())
                or row['status'] != 'enqueued' or row['verified_insert'] != 1
                or row['origin_profile'] != profile or row['queue_sha256'] != queue_hash
                or row['artifact_sha256'] != analysis['artifact_sha256']
                or row['payload_sha256'] != payload_hash or not row['notification_id']):
            raise ValueError('enqueue outcome uncertain; correlation requires reconciliation')
        return row['notification_id']

    class CorrelatedAdapter:
        def correlation_identity(self):
            return route[:2]

        def enqueue(self, actual_payload):
            class BoundAdapter:
                def correlation_identity(self):
                    return route[:2]

                def enqueue(self, item):
                    result = notify_adapter.enqueue(item)
                    # Do not let enqueue_once persist verified_insert on a moved queue.
                    if identity(notify_adapter) != route:
                        raise ValueError('notification identity changed; outcome uncertain')
                    return result

            result = enqueue_once(store, run_id, analysis['artifact_sha256'], payload, BoundAdapter())
            # Each fresh event claim is linked to the one verified run delivery.
            return dict(result, inserted=True)

    notifications = []
    for event in output.events:
        route = identity(notify_adapter)
        notifications.append(enqueue_event(store, run_id, analysis['artifact_sha256'],
            event, question, payload, CorrelatedAdapter(), verified_enqueue=verified_enqueue))
    own = [n for n in notifications if n['status'] != 'duplicate' or n['same_run']]
    if not own:
        previous = notifications[0]['previous_notification_id']
        return {'status': 'duplicate', 'new_authorization': False,
                'previous_notification_id': previous, 'notification_id': previous}
    with store._conn() as conn:
        if verified_enqueue(conn, route[0], route[2]) != own[0]['id']:
            raise ValueError('correlation changed')
    if any(n['id'] != own[0]['id'] for n in own):
        raise ValueError('correlation changed')
    notification = own[0]
    expected = {'run_id': run_id, 'artifact_sha256': analysis['artifact_sha256'],
                'analysis_sha256': analysis_hash, 'notification_id': notification['id']}
    if receipt_adapter is None:
        raise ValueError('trusted fixture receipt adapter required')
    receipt = receipt_adapter.verified_receipt(dict(expected))
    if (not isinstance(receipt, dict) or any(receipt.get(k) != v for k, v in expected.items())
            or receipt.get('decision') != 'approve' or not isinstance(receipt.get('receipt_id'), str)
            or not receipt['receipt_id'].strip()):
        raise ValueError('fixture receipt rejected')
    with store._conn() as conn:
        conn.execute('BEGIN IMMEDIATE')
        if verified_enqueue(conn, route[0], route[2]) != notification['id']:
            raise ValueError('correlation changed')
        conn.execute('CREATE TABLE IF NOT EXISTS synthetic_actions (run_id TEXT PRIMARY KEY, receipt_id TEXT NOT NULL UNIQUE, notification_id TEXT NOT NULL, analysis_sha256 TEXT NOT NULL, action TEXT NOT NULL)')
        conn.execute('INSERT INTO synthetic_actions VALUES (?,?,?,?,?)',
                     (run_id, receipt['receipt_id'], notification['id'], analysis_hash, 'fixture_approved'))
        finalize_collected_artifact(_TransactionStore(conn), run_id, analysis['findings'],
                                    artifact_manager=manager, expected_sha256=analysis['artifact_sha256'])
    return {'status': 'committed', 'notification_id': notification['id']}
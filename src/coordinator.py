"""Collected run consumer. HOLD: only use isolated state and fixture transports."""
import json
import os
import time
import unicodedata

from src.event_notifications import digest, enqueue_event, event_key, identity
from src.offline_consumer import _TransactionStore
from src.recovery import load_collected_artifact, finalize_collected_artifact


def _findings(output, decisions):
    findings = []
    for event in output.events:
        window = next((k for k, w in output.windows.items() if event.id in w.event_ids), None)
        if not window:
            raise ValueError('event outside collection')
        decision = decisions.get(event.id, {'kind': 'silent'})
        findings.append(dict(finding_id=digest([output.run_id, event.id]), run_id=output.run_id,
                             source=event.source, window=window, source_event_id=event.id,
                             dedup_key=digest(event.id), category=decision['kind'],
                             title=decision.get('title'), decision=decision))
    return findings


def _json(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False)


def _text(value, limit):
    return (isinstance(value, str) and value.strip() and len(value) <= limit
            and not any(unicodedata.category(c).startswith('C') for c in value))


def _message(item):
    kind = item['kind']
    body = item['body']
    if kind == 'approval':
        body += '\nAction: ' + _json(item['action']) + '\nReply exactly: APPROVE ' + digest(item)
    if len(body) > 3500:
        raise ValueError('notification too large')
    return {'title': kind + ': ' + item['title'], 'body': body}


def _parse(analysis, events):
    if (not isinstance(analysis, dict) or set(analysis) != {'decisions'}
            or not isinstance(analysis['decisions'], list) or len(analysis['decisions']) > 20):
        raise ValueError('invalid decisions')
    decisions = {}
    for item in analysis['decisions']:
        kind = item.get('kind') if isinstance(item, dict) else None
        if kind not in ('important_update', 'clarification', 'approval'):
            raise ValueError('invalid kind')
        keys = {'kind', 'event_id', 'title', 'body'}
        if kind == 'approval':
            keys.add('action')
            a = item.get('action')
            if (not isinstance(a, dict) or set(a) != {'kind', 'target', 'text'}
                    or a['kind'] != 'create_note' or a['target'] != 'sandbox'
                    or not _text(a['text'], 2000)):
                raise ValueError('unsupported action')
        if (set(item) != keys or not _text(item['title'], 170) or not _text(item['body'], 3500)
                or not isinstance(item['event_id'], str) or item['event_id'] not in events
                or item['event_id'] in decisions):
            raise ValueError('invalid decision or event')
        _message(item)
        decisions[item['event_id']] = item
    return decisions


def _guard(db, manager, run_id, sha, findings, *, commit=False):
    # The same checks gate planning, effect claims and atomic checkpoint advancement.
    db.execute('SAVEPOINT guard')
    db.execute('UPDATE coordinator_runs SET permit=1 WHERE run_id=?', (run_id,))
    finalize_collected_artifact(_TransactionStore(db), run_id, findings,
                                artifact_manager=manager, expected_sha256=sha)
    if not commit:
        db.execute('ROLLBACK TO guard')
    db.execute('RELEASE guard')


def _receipt(verifier, item, delivery, route, decision):
    # Trust ONLY a verifier independently looking up an authenticated reply by ID.
    # The actual producer CLI has no such API. No text/CLI fallback.
    receipt = verifier.verified_receipt(item['notification_id'])
    if receipt is None:
        return None
    expected = dict(notification_id=item['notification_id'], origin_profile=route[0],
                    session=route[2], telegram_chat_id=delivery['telegram_chat_id'],
                    telegram_message_id=delivery['telegram_message_id'],
                    sender_id=verifier.owner_id, is_bot=False, sender_chat=None,
                    decision_sha256=digest(decision))
    if (type(verifier.owner_id) is not int or verifier.owner_id <= 0
            or verifier.chat_id != delivery['telegram_chat_id'] or not isinstance(receipt, dict)
            or any(k not in receipt or _json(receipt[k]) != _json(v) for k, v in expected.items())
            or not _text(receipt.get('receipt_id'), 512)
            or not isinstance(receipt.get('answer'), str) or not receipt['answer'].strip()
            or len(receipt['answer']) > 8000):
        raise ValueError('unverified receipt')
    return receipt


def _execute(execute, decision, key):
    try:
        result = execute(dict(decision['action']), key)
        if (isinstance(result, dict) and result.get('status') in ('completed', 'failed', 'unknown')
                and 'result' in result):
            return result['status'], json.loads(_json(result['result']))
    except Exception:
        pass  # Intent is durable; timeout, exception and malformed response are ambiguous.
    return 'unknown', None


def coordinate(store, manager, run_id, notify, analysis=None, *, execute=None,
               fixture_verifier=None, analyze=None, clock=time.time):
    """Start with a model decision object; omit it on subsequent polls."""
    run = store.get_run(run_id)
    if not run:
        raise ValueError('unknown run')
    sha = run['result_sha256']
    output = load_collected_artifact(store, run_id, artifact_manager=manager)
    if analyze is not None:
        if analysis is not None:
            raise ValueError('choose one analysis source')
        with store._conn() as db:
            exists = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                "AND name='coordinator_runs'").fetchone()
            planned = exists and db.execute('SELECT 1 FROM coordinator_runs WHERE run_id=?',
                                             (run_id,)).fetchone()
        if not planned:
            analysis = analyze(output.model_dump(mode='json', by_alias=True))
    events = {event.id: event for event in output.events}
    with store._conn() as db:
        db.execute('BEGIN IMMEDIATE')
        db.execute("""CREATE TABLE IF NOT EXISTS coordinator_runs (
            run_id TEXT PRIMARY KEY, plan TEXT NOT NULL, binding TEXT NOT NULL,
            items TEXT NOT NULL, expires INTEGER NOT NULL, permit INTEGER DEFAULT 0, state_hash TEXT NOT NULL)""")
        db.execute("""CREATE TRIGGER IF NOT EXISTS coordinator_commit_guard
            BEFORE UPDATE OF status ON runs WHEN NEW.status='committed' AND EXISTS (
                SELECT 1 FROM coordinator_runs WHERE run_id=OLD.run_id AND permit=0)
            BEGIN SELECT RAISE(ABORT, 'coordinator pending'); END""")
        db.execute('CREATE TABLE IF NOT EXISTS coordinator_receipts '
                   '(receipt_id TEXT PRIMARY KEY, notification_id TEXT UNIQUE, evidence TEXT)')
        row = db.execute('SELECT * FROM coordinator_runs WHERE run_id=?', (run_id,)).fetchone()
        plan = row['plan'] if row and analysis is None else _json(analysis)
        decisions = _parse(json.loads(plan), events)
        findings = _findings(output, decisions)
        for eid, decision in decisions.items():
            event_key(events[eid], _message(decision))
        route = [*identity(notify)[::2], getattr(notify, 'binding_session', os.environ.get('HERMES_SESSION_ID'))] if decisions else []
        binding = digest([run_id, sha, plan, route])
        if row and binding != row['binding']:
            raise ValueError('changed analysis, artifact or destination')
        _guard(db, manager, run_id, sha, findings)
        if not row:
            items = []
            for eid, decision in decisions.items():
                seen = db.execute('SELECT 1 FROM processed_events WHERE event_source_id=?', (eid,))
                status = 'duplicate' if seen.fetchone() else 'new'
                items.append(dict(event_id=eid, kind=decision['kind'], status=status))
            expires = int(clock()) + 86400
            db.execute('INSERT INTO coordinator_runs VALUES (?,?,?,?,?,0,?)',
                       (run_id, plan, binding, _json(items), expires, digest([binding, items, expires])))
        else:
            items = json.loads(row['items'])
            expires = row['expires']
            if row['state_hash'] != digest([binding, items, expires]) or row['permit'] != 0:
                raise ValueError('decision state changed')
    snapshot = _json(items)

    def save(*, commit=False, receipt=None):
        nonlocal snapshot
        with store._conn() as db:
            db.execute('BEGIN IMMEDIATE')
            updated = db.execute('UPDATE coordinator_runs SET items=?, state_hash=? WHERE run_id=? AND '
                                 'binding=? AND items=? AND expires=? AND plan=? AND state_hash=? AND permit=0',
                                 (_json(items), digest([binding, items, expires]), run_id, binding,
                                  snapshot, expires, plan, digest([binding, json.loads(snapshot), expires])))
            if updated.rowcount != 1:
                raise ValueError('concurrent change')
            if receipt:
                db.execute('INSERT INTO coordinator_receipts VALUES (?,?,?)',
                           (receipt['receipt_id'], receipt['notification_id'], _json(receipt)))
            for entry in items:
                if 'notification_id' in entry:
                    key = entry['event_id']
                    hashes = event_key(events[key], _message(decisions[key]))[2:]
                    claim = db.execute("""SELECT 1 FROM event_notifications WHERE profile=?
                        AND queue_hash=? AND event_content_digest=? AND normalized_question_hash=?
                        AND run_id=? AND artifact_sha256=? AND status='sent' AND notification_id=?""",
                        (*route[:2], *hashes, run_id, sha, entry['notification_id'])).fetchone()
                    if not claim:
                        raise ValueError('event correlation changed')
                if 'receipt_id' in entry:
                    evidence = db.execute('SELECT evidence FROM coordinator_receipts '
                                          'WHERE receipt_id=? AND notification_id=?',
                                          (entry['receipt_id'], entry['notification_id'])).fetchone()
                    if not evidence or digest(json.loads(evidence[0])) != entry['evidence_sha256']:
                        raise ValueError('receipt changed')
            _guard(db, manager, run_id, sha, findings, commit=commit)
        snapshot = _json(items)

    for item in items:
        eid = item['event_id']
        decision = decisions[eid]
        if item['status'] == 'new' and clock() >= expires:
            raise ValueError('expired before enqueue; review required')
        if item['status'] == 'new':
            question = _message(decision)
            category = 'important_update' if item['kind'] == 'important_update' else 'needs_owner'
            payload = dict(question, category=category, source='attention-coordinator')
            result = enqueue_event(store, run_id, sha, events[eid], question, payload, notify)
            if result.get('inserted') is not True:
                raise ValueError('prior request requires reconciliation')
            item.update(status='pending', notification_id=result['id'])
            save()
        if item['status'] not in ('pending', 'blocked_no_verifier', 'waiting_reply', 'approved'):
            continue
        if clock() >= expires:
            item.update(status='expired' if 'parent' in item else 'unknown')
            save()
            continue
        delivery = notify.status(item['notification_id'])
        if (delivery.get('id') != item['notification_id'] or delivery.get('origin_profile') != route[0]
                or [*identity(notify)[::2], getattr(notify, 'binding_session', os.environ.get('HERMES_SESSION_ID'))] != route):
            raise ValueError('notification binding changed')
        if delivery.get('status') == 'pending' and item['status'] == 'pending':
            if (delivery.get('channel') == 'bot_chat' and item['kind'] == 'important_update'
                    and getattr(notify, 'durable_notice', lambda _: False)(item['notification_id'])):
                item.update(status='outboxed')
                save()
            continue
        if delivery.get('channel') == 'bot_chat':
            # A settled notice is not a Telegram reply anchor or an authorization.
            parent = [delivery.get('session_id'), delivery.get('delivery_id')]
            if (delivery.get('status') == 'delivered' and item['kind'] == 'important_update'
                    and _text(parent[0], 512) and _text(parent[1], 68)
                    and parent[1].startswith('bot:') and item.setdefault('parent', parent) == parent):
                item.update(status='delivered')
            else:
                item.update(status='unknown')
            save()
            continue
        if (delivery.get('status') != 'delivered' or type(delivery.get('telegram_message_id')) is not int
                or delivery['telegram_message_id'] <= 0 or not _text(delivery.get('telegram_chat_id'), 64)):
            item.update(status='unknown')
            save()
            continue
        parent = [delivery['telegram_chat_id'], delivery['telegram_message_id']]
        if item.setdefault('parent', parent) != parent:
            raise ValueError('parent changed')
        if item['kind'] == 'important_update':
            item.update(status='delivered')
            save()
            continue
        if item['status'] != 'approved':
            if fixture_verifier is None:
                item.update(status='blocked_no_verifier')
                save()
                continue
            receipt = _receipt(fixture_verifier, item, delivery, route, decision)
            if not receipt:
                item.update(status='waiting_reply')
                save()
                continue
            answer = receipt['answer']
            item.update(answer=answer, receipt_id=receipt['receipt_id'], evidence_sha256=digest(receipt))
            if item['kind'] == 'clarification':
                item.update(status='answered')
            elif answer != 'APPROVE ' + digest(decision):
                item.update(status='denied')
            else:
                item.update(status='approved')
            save(receipt=receipt)
        if item['status'] == 'approved' and execute is not None:
            if clock() >= expires:
                item.update(status='expired')
                save()
                continue
            key = digest([binding, eid, item['notification_id'], item['receipt_id']])
            item.update(status='unknown', idempotency_key=key)
            save()  # compare-and-swap BEFORE leaving SQLite. Never reclaim unknown.
            status, result = _execute(execute, decision, key)
            item.update(status=status, result=result)
            save()
    terminal = {'outboxed', 'duplicate', 'delivered', 'answered', 'denied', 'completed', 'expired'}
    waiting = [i['status'] for i in items if i['status'] not in terminal]
    if not waiting:
        save(commit=True)
        return {'status': 'committed', 'items': items}
    return {'status': 'unknown' if 'unknown' in waiting else waiting[0], 'items': items}
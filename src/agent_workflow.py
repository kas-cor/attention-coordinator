"""Collected-run analysis and question enqueue; never interprets a reply."""
import hashlib
import json

from src.event_notifications import enqueue_event, event_identity
from src.offline_consumer import _validate
from src.recovery import load_collected_artifact


def enqueue_questions(store, manager, analysis, adapter):
    # Snapshot caller input before validation and bind the complete snapshot.
    analysis = json.loads(json.dumps(analysis, ensure_ascii=False, allow_nan=False))
    if not isinstance(analysis, dict):
        raise ValueError('invalid analysis')
    questions = analysis.get('questions')
    if (not isinstance(questions, list) or not questions or len(questions) > 20
            or any(not isinstance(q, dict) or set(q) != {'title', 'body', 'finding_id'}
                   or any(not isinstance(q[k], str) or not q[k].strip() or len(q[k]) > 4000
                          for k in ('title', 'body', 'finding_id')) for q in questions)):
        raise ValueError('invalid questions')
    findings = analysis.get('findings')
    if isinstance(findings, list):
        ids = [finding.get('finding_id') for finding in findings if isinstance(finding, dict)]
        if all(isinstance(value, str) for value in ids) and len(ids) != len(set(ids)):
            raise ValueError('duplicate finding id')
    # confirmed is not an authorization and is not needed for question enqueue.
    validated = dict(analysis, confirmed=True)
    _validate(store, manager, validated)
    output = load_collected_artifact(store, analysis['run_id'], artifact_manager=manager)
    events = {event.id: event for event in output.events}
    finding_ids = set()
    for finding in analysis['findings']:
        if any(not isinstance(finding.get(key), str) or not finding[key].strip()
               for key in ('finding_id', 'run_id', 'dedup_key', 'window', 'source', 'source_event_id')):
            raise ValueError('invalid finding fields')
        event = events.get(finding['source_event_id'])
        if event is None or event.source != finding['source']:
            raise ValueError('finding source mismatch')
        event_identity(event)
        if finding['finding_id'] in finding_ids:
            raise ValueError('duplicate finding id')
        finding_ids.add(finding['finding_id'])
    if any(q['finding_id'] not in finding_ids for q in questions):
        raise ValueError('question finding mismatch')
    canonical = json.dumps(analysis, sort_keys=True, separators=(',', ':'), ensure_ascii=False)
    analysis_hash = hashlib.sha256(canonical.encode()).hexdigest()
    for question in questions:
        if len(question['title'].strip()) > 200 or len(('Question: ' + question['title'] + '\n\n' + question['body']).strip()) > 3500:
            raise ValueError('notification payload is too long')
    with store._conn() as conn:
        conn.execute('BEGIN IMMEDIATE')
        conn.execute('CREATE TABLE IF NOT EXISTS question_run_bindings (run_id TEXT PRIMARY KEY, analysis_sha256 TEXT NOT NULL)')
        row = conn.execute('SELECT analysis_sha256 FROM question_run_bindings WHERE run_id=?', (analysis['run_id'],)).fetchone()
        if row and row['analysis_sha256'] != analysis_hash:
            raise ValueError('analysis correlation mismatch')
        if not row:
            conn.execute('INSERT INTO question_run_bindings VALUES (?,?)', (analysis['run_id'], analysis_hash))
    findings_by_id = {f['finding_id']: f for f in analysis['findings']}
    results = []
    for question in questions:
        _validate(store, manager, validated)
        finding = findings_by_id[question['finding_id']]
        event = events[finding['source_event_id']]
        payload = {'category': 'needs_owner', 'source': 'attention-coordinator',
                   'title': question['title'], 'body': 'Question: ' + question['title'] + '\n\n' + question['body']}
        if len(payload['title'].strip()) > 200 or len(payload['body'].strip()) > 3500:
            raise ValueError('notification payload is too long')
        with store._conn() as conn:
            conn.execute('BEGIN IMMEDIATE')
            conn.execute('CREATE TABLE IF NOT EXISTS question_validation_claims (run_id TEXT PRIMARY KEY, analysis_sha256 TEXT NOT NULL)')
            if conn.execute('SELECT 1 FROM question_validation_claims WHERE run_id=?', (analysis['run_id'],)).fetchone():
                raise ValueError('enqueue validation uncertain; reconciliation required')
            conn.execute('INSERT INTO question_validation_claims VALUES (?,?)', (analysis['run_id'], analysis_hash))
        results.append(enqueue_event(store, analysis['run_id'], analysis['artifact_sha256'], event, question, payload, adapter))
        try:
            _validate(store, manager, validated)
        except Exception as exc:
            raise ValueError('state changed after enqueue; reconciliation required') from exc
        with store._conn() as conn:
            conn.execute('DELETE FROM question_validation_claims WHERE run_id=? AND analysis_sha256=?', (analysis['run_id'], analysis_hash))
    if len(results) == 1:
        return dict(results[0], results=results)
    duplicates = sum(r['status'] == 'duplicate' for r in results)
    status = 'duplicate' if duplicates == len(results) else 'mixed' if duplicates else 'enqueued'
    return {'status': status, 'new_authorization': False, 'results': results}
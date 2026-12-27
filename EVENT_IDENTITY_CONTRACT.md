# Source-Qualified Canonical Event Identity and Version

## Overview

This document describes the contracts and known limitations for the source-qualified canonical event identity implementation in the Attention Coordinator collector.

## Event Schema v1.1

### Core Changes

- **`version` field**: Added to all events (default=1) for schema versioning
- **Source-qualified IDs**: Event IDs now include verifiable source identity
- **Explicit identity fields**: Separate fields instead of ambiguous concatenation

### Gmail Events

**Required fields:**
- `id`: Format `gmail:{mailbox}:msg-{message_id}` (e.g., `gmail:user@example.com:msg-123abc`)
- `source`: `"gmail"`
- `version`: `1`
- `mailbox`: Verified Gmail mailbox identity (e.g., `user@example.com`) — **required, fail-closed if missing**
- `occurred_at`: ISO8601 UTC timestamp
- `actor`: From address
- `title`: Subject line
- `content`: Body text (truncated to 5000 chars)
- `references.message_id`: Gmail message ID
- `references.thread_id`: Gmail thread ID (optional)
- `metadata.unread`: Boolean (mutable, excluded from fingerprint)
- `metadata.attachments`: List of filenames

**Fail-closed behavior:**
- If `gws_user_id` is `"me"` (default/unresolved) → collection fails with `status="failed"`, `complete=false`, error: "mailbox identity not configured"
- If `gws_user_id` is empty → collection fails with same error
- No guessing of mailbox identity from message headers

### Sessions Events

**Required fields:**
- `id`: Format `hermes:{profile_id}:{session_id}:{message_id}` (e.g., `hermes:worker:sess-123:42`)
- `source`: `"hermes_sessions"`
- `version`: `1`
- `profile_id`: Profile directory name (e.g., `worker`)
- `session_id`: Session UUID from database
- `session_type`: One of `bot_room`, `cron`, `webhook`
- `message_id`: Message ID within session (integer as string)
- `occurred_at`: ISO8601 UTC timestamp
- `actor`: Role (`user`, `assistant`, `tool`)
- `title`: Tool name or "message"
- `content`: Message content (truncated to 5000 chars)
- `references.message_id`: Same as `message_id`
- `references.event_id`: Tool call ID (optional)
- `metadata.status`: Optional status (mutable, excluded from fingerprint)

## Content Fingerprint (Stable Deduplication)

The content fingerprint for deduplication **excludes mutable metadata**:

```python
event_for_fingerprint = {
    'id': event.id,
    'source': event.source,
    'version': event.version,
    'occurred_at': event.occurred_at,
    'actor': event.actor,
    'title': event.title,
    'content': event.content,
    'references': {
        'message_id': event.references.message_id,
        'thread_id': event.references.thread_id,
    },
}
```

**Excluded from fingerprint:**
- `metadata.unread` (Gmail)
- `metadata.status` (Sessions)
- `metadata.attachments` (Gmail - content not affecting identity)

This ensures that read/unread changes or status transitions don't cause duplicate notifications.

## Event Notification Deduplication

### Source-Qualified Dedup Key

The dedup key in `event_notifications` table is now:

```
(source, identity, event_content_digest, normalized_question_hash)
```

Where:
- `source`: `"gmail"` or `"hermes_sessions"`
- `identity`: mailbox (Gmail) or profile_id (Sessions)
- `event_content_digest`: SHA-256 of stable event fields (see above)
- `normalized_question_hash`: SHA-256 of normalized question title+body

### Legacy Compatibility (Additive, Fail-Closed)

The implementation maintains backward compatibility with legacy `notify_correlations` table:

1. **Legacy reconciliation check**: If legacy correlations exist without corresponding `event_notifications` entries, enqueue fails with "legacy correlation requires reconciliation"
2. **No automatic migration**: Legacy records are never automatically migrated or backfilled
3. **Fail-closed**: Operator must explicitly reconcile before proceeding
4. **Additive**: New event-based deduplication works alongside legacy; does not replace or delete legacy data

### Identity Verification

Before enqueueing:
1. Extract source-qualified identity from event (fails if missing required fields)
2. Build stable content fingerprint (excluding mutable metadata)
3. Check for existing dedup entry with same (source, identity, event_hash, question_hash)
4. If exists and was sent → return duplicate
5. If exists but uncertain → fail with "enqueue outcome uncertain; reconciliation required"
6. If legacy correlations exist without event_notifications → fail with "legacy correlation requires reconciliation"

After enqueueing:
1. Verify adapter identity hasn't changed
2. Update status to 'sent' with notification_id

## Known Limitations

### 1. No Live Gmail Identity Verification

The `mailbox` field is taken from `gws_user_id` configuration. There is no runtime verification that the Gmail API actually returns messages for that mailbox. The `gws` CLI may return messages from a different account if OAuth tokens are misconfigured.

**Mitigation**: Operator must ensure `gws_user_id` matches the authorized account in `gws` config.

### 2. Sessions Profile Identity from Database

The `profile_id` is taken from the session's `profile_name` column in the database, which may differ from the profile directory name. The implementation uses `session.profile_name or profile_directory_name`.

**Limitation**: If the database contains incorrect profile_name, events will have wrong identity.

### 3. No Cross-Source Collision Detection

Events from different sources (gmail vs hermes_sessions) with identical content fingerprints but different source/identity are treated as distinct. This is by design.

### 4. Version Field Not Yet Used for Migration

The `version` field is set to 1 but no migration logic exists for future schema changes.

### 5. Message ID Collision Risk (Sessions)

The `message_id` is the database primary key (integer). If multiple profiles have sessions with same message IDs, the `hermes:{profile}:{session}:{message_id}` format prevents collisions. However, if a session is moved between profiles, identity changes.

### 6. Legacy Reconciliation Manual

There is no automated tool for reconciling legacy `notify_correlations` entries. Operator must:
1. Export legacy correlations
2. Match to events by run_id and content
3. Manually insert into `event_notifications`
4. Verify no duplicates

### 7. No Network/External Identity Verification

The implementation assumes the local configuration and database are trusted. An attacker with write access to config or database can forge event identities.

### 8. Test Coverage Gaps

- Synthetic tests only (no live Gmail)
- No integration tests with real `gws` CLI
- No tests for cross-profile session collision
- No tests for version migration

## Configuration Requirements

### Gmail Adapter

```yaml
# config.yaml or environment
gws_user_id: "user@example.com"  # MUST be explicit email, NOT "me"
```

### Sessions Adapter

Uses profile directory name and database session `profile_name` column. No additional configuration required.

## Testing

Run offline tests on kas-cor PC:

```bash
# In isolated Docker container (python:3.12-slim --network none)
# With synthetic HOME and copied dependencies
python -m pytest tests/test_event_identity.py tests/test_collection_regressions.py tests/test_gmail_artifact_hardening.py -q
```

Expected: All tests pass (17+ tests for core identity functionality).

## Migration Path

1. Update `gws_user_id` in all profiles from `"me"` to explicit email address
2. Run collection once — will fail-closed if identity missing
3. Verify events have new source-qualified IDs
4. Update any downstream consumers expecting old ID format
5. Legacy `notify_correlations` entries require manual reconciliation before new notifications can proceed

## Future Considerations

- Add `version` migration logic when schema evolves
- Consider adding cryptographic proof of mailbox ownership
- Evaluate adding `source_instance_id` for multi-instance deployments
- Document reconciliation procedure for legacy correlations
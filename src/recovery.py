"""Atomic, side-effect-free recovery guards for delivered triggers."""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import time
from pathlib import Path

TERMINAL_RUN_STATES = {"committed", "completed", "processed", "cancelled"}
ACTIVE_RUN_STATES = {
    "accepted", "created", "delivered", "collecting", "collected", "analyzing",
    "notifying", "delegating", "pending", "running",
}


def _unknown_run(conn):
    known = sorted(ACTIVE_RUN_STATES | TERMINAL_RUN_STATES | {'failed'})
    return conn.execute('SELECT run_id,status FROM runs WHERE status IS NULL OR status NOT IN (' + ','.join('?' for _ in known) + ') LIMIT 1', known).fetchone()


def load_collected_artifact(store, run_id: str, *, artifact_manager=None):
    """Load the recorded artifact without invoking collectors or external effects."""
    from datetime import datetime
    from src.schema import CollectorOutput

    run = store.get_run(run_id)
    if not run or run["status"] != "collected" or not run["result_path"]:
        raise ValueError("run has no resumable collected artifact")
    try:
        digest = run["result_sha256"]
    except (KeyError, IndexError):
        digest = None
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("run lacks trusted artifact digest")
    data = (artifact_manager.read_artifact_bytes(run["result_path"]) if artifact_manager is not None
            else Path(run["result_path"]).read_bytes())
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("artifact digest mismatch")
    output = CollectorOutput.validate_json(data)

    def timestamp(value):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.utcoffset() is None:
            raise ValueError("timestamp must include timezone")
        return parsed.timestamp()

    if (output.run_id != run_id or output.trigger_id != run["trigger_id"]
            or timestamp(output.cutoff_at) != run["cutoff_at"]):
        raise ValueError("artifact run, trigger or cutoff mismatch")
    if output.schema_version != "1.0" or output.status != "ok" or output.errors:
        raise ValueError("artifact is not complete")
    if not output.sources or any(s.status != "ok" or not s.complete or s.error or s.errors for s in output.sources):
        raise ValueError("artifact sources are not complete")
    expected = json.loads(run["windows_json"])
    actual = {name: w.model_dump(by_alias=True) for name, w in output.windows.items()}
    if not expected or set(expected) != set(actual):
        raise ValueError("artifact windows mismatch")
    events = {event.id: event for event in output.events}
    if len(events) != len(output.events):
        raise ValueError("duplicate artifact event")
    for name, window in actual.items():
        planned = expected[name]
        if any(window.get(key) != planned.get(key) for key in ("status", "from", "to")):
            raise ValueError("artifact windows mismatch")
        if window["status"] not in {"ready", "not_due"}:
            raise ValueError("artifact window incomplete")
        start = timestamp(window["from"])
        if start > run["cutoff_at"]:
            raise ValueError("window starts after cutoff")
        if window["status"] == "ready":
            if not window["to"] or timestamp(window["to"]) != run["cutoff_at"] or start >= run["cutoff_at"]:
                raise ValueError("invalid ready window")
            ids = [event.id for event in output.events if start <= timestamp(event.occurred_at) < run["cutoff_at"]]
            if len(set(window["event_ids"])) != len(window["event_ids"]) or set(ids) != set(window["event_ids"]):
                raise ValueError("artifact window events mismatch")
        elif window["to"] is not None or window["event_ids"]:
            raise ValueError("invalid not-due window")
    return output


def finalize_collected_artifact(store, run_id: str, findings: list[dict], *, artifact_manager=None, expected_sha256=None) -> None:
    """Commit validated findings and checkpoints together, or change nothing.

    Previously processed events are reused only with a matching versioned content
    identity. Unknown identities fail closed. This function does not send effects.
    """
    from datetime import datetime

    with store._conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        run = conn.execute("SELECT * FROM runs WHERE run_id=?", (run_id,)).fetchone()
        if not run or run["status"] != "collected" or not run["result_path"]:
            raise ValueError("run is not collected")
        artifact_path = Path(run["result_path"])
        read = (lambda: artifact_manager.read_artifact_bytes(str(artifact_path))) if artifact_manager else artifact_path.read_bytes
        before = read()
        if expected_sha256 is not None and hashlib.sha256(before).hexdigest() != expected_sha256:
            raise ValueError("artifact digest mismatch")
        from src.schema import CollectorOutput
        class SnapshotManager:
            def read_artifact_bytes(self, path):
                return before
        class TransactionStore:
            def get_run(self, key):
                return conn.execute("SELECT * FROM runs WHERE run_id=?", (key,)).fetchone()
        output = load_collected_artifact(TransactionStore(), run_id, artifact_manager=SnapshotManager())
        if read() != before:
            raise ValueError("artifact changed while loading")
        event_ids = {event.id for event in output.events}
        if {finding.get("source_event_id") for finding in findings} != event_ids:
            raise ValueError("all artifact events must have findings")
        now = int(time.time())
        for name, window in output.windows.items():
            data = window.model_dump(by_alias=True)
            if data["status"] != "ready":
                continue
            start = int(datetime.fromisoformat(data["from"].replace("Z", "+00:00")).timestamp())
            row = conn.execute("SELECT ts FROM checkpoints WHERE window=?", (name,)).fetchone()
            if row is None or row["ts"] != start:
                raise ValueError(f"checkpoint conflict for {name}")
            conn.execute("UPDATE checkpoints SET ts=?,updated_at=? WHERE window=?", (run["cutoff_at"], now, name))
        raw_events = json.loads(before)["events"]
        from src.event_notifications import digest, event_identity
        # Keep the raw identity for legacy records. Only ignore mutable metadata
        # on schema-qualified events; never drop unknown top-level fields.
        identities = {}
        for event, model in zip(raw_events, output.events):
            stable = event.copy()
            if event.get('mailbox') or event.get('profile_id'):
                event_identity(model)
                stable.pop('metadata', None)
            identities[event['id']] = (digest(stable), digest(event))
        conn.execute("CREATE TABLE IF NOT EXISTS processed_event_identity (event_source_id TEXT PRIMARY KEY, version INTEGER NOT NULL, sha256 TEXT NOT NULL)")
        seen = set()
        for finding in findings:
            if finding.get("run_id") != run_id or finding.get("source_event_id") not in event_ids:
                raise ValueError("finding does not belong to artifact")
            if finding.get("window") not in output.windows:
                raise ValueError("finding window does not belong to artifact")
            if finding["source_event_id"] not in output.windows[finding["window"]].event_ids:
                raise ValueError("finding event does not belong to window")
            event_id = finding["source_event_id"]
            if event_id in seen:
                raise sqlite3.IntegrityError("duplicate event finding")
            seen.add(event_id)
            previous = conn.execute("SELECT finding_id,run_id FROM processed_events WHERE event_source_id=?", (event_id,)).fetchone()
            identity = conn.execute("SELECT version,sha256 FROM processed_event_identity WHERE event_source_id=?", (event_id,)).fetchone()
            if previous:
                if (not identity or identity["version"] != 1 or identity["sha256"] not in identities[event_id]
                        or not conn.execute("SELECT 1 FROM findings WHERE finding_id=? AND run_id=? AND source_event_id=?", (previous["finding_id"], previous["run_id"], event_id)).fetchone()):
                    raise ValueError("processed event identity conflict or unknown")
                continue
            if identity:
                raise ValueError("orphan event identity")
            conn.execute(
                "INSERT INTO findings (finding_id,run_id,dedup_key,window,source,source_event_id,title,urgency,category,status,created_at,updated_at,payload_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (finding["finding_id"], run_id, finding["dedup_key"], finding["window"], finding["source"], finding["source_event_id"], finding.get("title"), finding.get("urgency"), finding.get("category"), finding.get("status", "new"), now, now, json.dumps(finding)),
            )
            conn.execute("INSERT INTO processed_events (event_source_id,finding_id,run_id,processed_at) VALUES (?,?,?,?)", (finding["source_event_id"], finding["finding_id"], run_id, now))
            conn.execute("INSERT INTO processed_event_identity VALUES (?,1,?)", (event_id, identities[event_id][0]))
        triggers = conn.execute("SELECT trigger_id,status FROM triggers WHERE run_id=?", (run_id,)).fetchall()
        if run["trigger_id"] and not any(row["trigger_id"] == run["trigger_id"] for row in triggers):
            raise ValueError("missing canonical trigger")
        if any(row["status"] not in {"accepted", "delivered", "coalesced"} for row in triggers):
            raise ValueError("trigger state conflict")
        if read() != before:
            raise ValueError("artifact changed during finalization")
        conn.execute("UPDATE runs SET status='committed',completed_at=?,error=NULL WHERE run_id=?", (now, run_id))
        conn.execute("UPDATE triggers SET status='processed',updated_at=? WHERE run_id=?", (now, run_id))


def execute_effect_once(store, run_id: str, finding_id: str, kind: str, operation):
    """Record intent before calling an effect; any uncertain outcome blocks retries."""
    if kind not in {"notification", "delegation"} or not finding_id:
        raise ValueError("invalid effect")
    with store._conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        run = conn.execute("SELECT status FROM runs WHERE run_id=?", (run_id,)).fetchone()
        if not run or run["status"] != "committed":
            raise ValueError("run cannot execute effect")
        if not conn.execute("SELECT 1 FROM findings f JOIN processed_events p ON p.finding_id=f.finding_id AND p.run_id=f.run_id AND p.event_source_id=f.source_event_id WHERE f.finding_id=? AND f.run_id=?", (finding_id, run_id)).fetchone():
            raise ValueError("effect requires a committed finding in this run")
        table = "notifications" if kind == "notification" else "delegated_tasks"
        if conn.execute(f"SELECT 1 FROM {table} WHERE finding_id=?", (finding_id,)).fetchone():
            raise ValueError("effect already recorded")
        conn.execute("CREATE TABLE IF NOT EXISTS recovery_effects (finding_id TEXT NOT NULL, kind TEXT NOT NULL, run_id TEXT NOT NULL, status TEXT NOT NULL, PRIMARY KEY(finding_id,kind))")
        try:
            conn.execute("INSERT INTO recovery_effects VALUES (?,?,?,'uncertain')", (finding_id, kind, run_id))
        except sqlite3.IntegrityError as exc:
            raise ValueError("effect already attempted or uncertain") from exc
    result = operation()
    if result is not True:
        raise ValueError("effect outcome uncertain; reconciliation required")
    with store._conn() as conn:
        conn.execute("UPDATE recovery_effects SET status='completed' WHERE finding_id=? AND kind=? AND run_id=? AND status='uncertain'", (finding_id, kind, run_id))
    return result


def _ensure_compatible_schema(conn: sqlite3.Connection) -> None:
    tables = {
        row[0]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }
    if not {"runs", "triggers"}.issubset(tables):
        raise RuntimeError("recovery requires existing runs and triggers tables")

    columns = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
    additions = {
        "started_at": "INTEGER",
        "completed_at": "INTEGER",
        "error": "TEXT",
        "windows_json": "TEXT NOT NULL DEFAULT '{}'",
        "result_sha256": "TEXT",
    }
    for name, declaration in additions.items():
        if name not in columns:
            conn.execute(f"ALTER TABLE runs ADD COLUMN {name} {declaration}")
    columns = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
    if "created_at" in columns:
        conn.execute("UPDATE runs SET started_at=created_at WHERE started_at IS NULL")
    columns = {row[1] for row in conn.execute("PRAGMA table_info(triggers)")}
    if "cutoff_at" not in columns:
        conn.execute("ALTER TABLE triggers ADD COLUMN cutoff_at INTEGER")


def _run_id_for_trigger(trigger_id: str) -> str:
    digest = hashlib.sha256(trigger_id.encode("utf-8")).hexdigest()[:20]
    return f"recovery-{digest}"


def claim_recovery(
    state_db: str | Path,
    trigger_id: str,
    cutoff_at: int,
    *,
    dry_run: bool = False,
) -> dict:
    """Atomically reserve/resume the exact trigger, without sending side effects.

    The recovery operation only changes trigger/run bookkeeping. It never writes
    findings, notifications, delegated tasks, or checkpoints.
    """
    if not trigger_id.strip():
        raise ValueError("trigger_id must be non-empty")

    db_path = Path(state_db).resolve()
    conn = sqlite3.connect(
        f"file:{db_path}?mode=ro" if dry_run else str(db_path),
        timeout=15,
        isolation_level=None,
        uri=dry_run,
    )
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("BEGIN" if dry_run else "BEGIN IMMEDIATE")
        if dry_run:
            tables = {
                row[0]
                for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            if not {"runs", "triggers"}.issubset(tables):
                raise RuntimeError("recovery requires existing runs and triggers tables")
        else:
            _ensure_compatible_schema(conn)
        unknown = _unknown_run(conn)
        if unknown:
            conn.rollback()
            return {'action': 'blocked_unknown_run_status', 'run_id': unknown['run_id'], 'writes_performed': False}
        run_columns = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
        order_column = "started_at" if "started_at" in run_columns else "created_at" if "created_at" in run_columns else "rowid"
        now = int(time.time())
        trigger_columns = {row[1] for row in conn.execute("PRAGMA table_info(triggers)")}
        cutoff_expr = "cutoff_at" if "cutoff_at" in trigger_columns else "NULL AS cutoff_at"
        trigger = conn.execute(
            f"SELECT trigger_id,run_id,status,{cutoff_expr} FROM triggers WHERE trigger_id=?",
            (trigger_id,),
        ).fetchone()

        if trigger and trigger["status"] in {"processed", "committed"}:
            result = {"action": "already_processed", "trigger_id": trigger_id, "run_id": trigger["run_id"]}
            conn.rollback()
            return result

        if trigger and trigger["status"] == "coalesced":
            conn.rollback()
            return {"action": "blocked_coalesced", "trigger_id": trigger_id, "run_id": trigger["run_id"]}

        run = None
        if trigger and trigger["run_id"]:
            run = conn.execute("SELECT * FROM runs WHERE run_id=?", (trigger["run_id"],)).fetchone()
        if run is None:
            run = conn.execute(
                f"SELECT * FROM runs WHERE trigger_id=? ORDER BY {order_column} DESC LIMIT 1",
                (trigger_id,),
            ).fetchone()

        if run:
            if run["status"] in TERMINAL_RUN_STATES:
                result = {"action": "already_processed", "trigger_id": trigger_id, "run_id": run["run_id"]}
                conn.rollback()
                return result
            if int(run["cutoff_at"]) != int(cutoff_at):
                result = {"action": "blocked_cutoff_mismatch", "trigger_id": trigger_id, "run_id": run["run_id"]}
                conn.rollback()
                return result
            run_id = run["run_id"]
            if not dry_run:
                conn.execute(
                    "UPDATE triggers SET run_id=?,status='delivered',cutoff_at=?,updated_at=? WHERE trigger_id=?",
                    (run_id, int(cutoff_at), now, trigger_id),
                )
            result = {"action": "resume", "trigger_id": trigger_id, "run_id": run_id}
            if dry_run:
                conn.rollback()
            else:
                conn.commit()
            return result

        active = conn.execute(
            "SELECT run_id,trigger_id,status FROM runs WHERE lower(status) IN ("
            + ",".join("?" for _ in ACTIVE_RUN_STATES)
            + ") ORDER BY " + order_column + " DESC LIMIT 1",
            tuple(sorted(ACTIVE_RUN_STATES)),
        ).fetchone()
        if active:
            result = {
                "action": "blocked_active_run",
                "trigger_id": trigger_id,
                "active_run_id": active["run_id"],
                "active_trigger_id": active["trigger_id"],
                "active_status": active["status"],
            }
            conn.rollback()
            return result

        run_id = _run_id_for_trigger(trigger_id)
        existing_id = conn.execute("SELECT run_id FROM runs WHERE run_id=?", (run_id,)).fetchone()
        if existing_id:
            result = {"action": "blocked_run_id_collision", "trigger_id": trigger_id}
            conn.rollback()
            return result

        if not dry_run:
            run_columns = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
            values = {
                "run_id": run_id,
                "trigger_id": trigger_id,
                "status": "created",
                "cutoff_at": int(cutoff_at),
                "result_path": None,
                "created_at": now,
                "updated_at": now,
                "started_at": now,
                "completed_at": None,
                "error": None,
                "windows_json": "{}",
            }
            insert_columns = [name for name in values if name in run_columns]
            conn.execute(
                f"INSERT INTO runs ({','.join(insert_columns)}) VALUES ({','.join('?' for _ in insert_columns)})",
                tuple(values[name] for name in insert_columns),
            )
            trigger_columns = {row[1] for row in conn.execute("PRAGMA table_info(triggers)")}
            trigger_values = {
                "trigger_id": trigger_id,
                "run_id": run_id,
                "status": "delivered",
                "cutoff_at": int(cutoff_at),
                "created_at": now,
                "updated_at": now,
            }
            if trigger:
                conn.execute(
                    "UPDATE triggers SET run_id=?,status='delivered',cutoff_at=?,updated_at=? WHERE trigger_id=?",
                    (run_id, int(cutoff_at), now, trigger_id),
                )
            else:
                insert_columns = [name for name in trigger_values if name in trigger_columns]
                conn.execute(
                    f"INSERT INTO triggers ({','.join(insert_columns)}) VALUES ({','.join('?' for _ in insert_columns)})",
                    tuple(trigger_values[name] for name in insert_columns),
                )
        result = {"action": "resume", "trigger_id": trigger_id, "run_id": run_id}
        if dry_run:
            conn.rollback()
        else:
            conn.commit()
        return result
    except Exception:
        if conn.in_transaction:
            conn.rollback()
        raise
    finally:
        conn.close()


def existing_side_effects(state_db: str | Path, finding_ids: list[str]) -> dict:
    """Return finding IDs that already have a notification or delegated task."""
    unique_ids = sorted(set(finding_ids))
    if not unique_ids:
        return {"already_notified": [], "already_delegated": []}
    conn = sqlite3.connect(f"file:{Path(state_db)}?mode=ro", uri=True)
    try:
        placeholders = ",".join("?" for _ in unique_ids)
        notifications = {
            row[0]
            for row in conn.execute(
                f"SELECT DISTINCT finding_id FROM notifications WHERE finding_id IN ({placeholders})",
                unique_ids,
            )
        }
        delegated = {
            row[0]
            for row in conn.execute(
                f"SELECT DISTINCT finding_id FROM delegated_tasks WHERE finding_id IN ({placeholders})",
                unique_ids,
            )
        }
        return {
            "already_notified": sorted(notifications),
            "already_delegated": sorted(delegated),
        }
    finally:
        conn.close()


def plan_recovery_batch(
    state_db: str | Path,
    triggers: list[dict[str, int | str]],
    *,
    cutoff_at: int | None = None,
) -> dict:
    """Prepare a read-only plan that coalesces unique delivered triggers."""
    if not triggers:
        return {"action": "blocked_empty_batch", "writes_performed": False}

    unique: dict[str, int] = {}
    for item in triggers:
        trigger_id = item.get("trigger_id")
        cutoff = item.get("cutoff_at")
        if not isinstance(trigger_id, str) or not trigger_id.strip() or not isinstance(cutoff, int):
            return {"action": "blocked_invalid_trigger", "writes_performed": False}
        previous = unique.get(trigger_id)
        if previous is not None and previous != cutoff:
            return {
                "action": "blocked_cutoff_conflict",
                "trigger_id": trigger_id,
                "writes_performed": False,
            }
        unique[trigger_id] = cutoff

    ordered = sorted(unique.items(), key=lambda item: (item[1], item[0]))
    canonical_trigger_id, latest_trigger_cutoff = ordered[-1]
    if cutoff_at is not None and cutoff_at < latest_trigger_cutoff:
        return {"action": "blocked_cutoff_before_trigger", "writes_performed": False}
    effective_cutoff = cutoff_at if cutoff_at is not None else latest_trigger_cutoff
    batch_payload = json.dumps(
        {"triggers": ordered, "cutoff_at": effective_cutoff}, separators=(",", ":")
    )
    digest = hashlib.sha256(batch_payload.encode("utf-8")).hexdigest()[:20]
    run_id = f"recovery-batch-{digest}"

    db_path = Path(state_db).resolve()
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", timeout=15, isolation_level=None, uri=True)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("BEGIN")
        tables = {
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        if not {"runs", "triggers", "checkpoints"}.issubset(tables):
            return {"action": "blocked_state_schema", "writes_performed": False}
        unknown = _unknown_run(conn)
        if unknown:
            return {'action': 'blocked_unknown_run_status', 'run_id': unknown['run_id'], 'writes_performed': False}
        run_columns = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
        order_column = "started_at" if "started_at" in run_columns else "created_at" if "created_at" in run_columns else "rowid"

        placeholders = ",".join("?" for _ in ordered)
        ids = [trigger_id for trigger_id, _ in ordered]
        existing_trigger_rows = conn.execute(
            f"SELECT trigger_id,status,run_id FROM triggers WHERE trigger_id IN ({placeholders})",
            ids,
        ).fetchall()
        if existing_trigger_rows:
            return {
                "action": "blocked_existing_trigger",
                "existing_trigger_count": len(existing_trigger_rows),
                "writes_performed": False,
            }
        existing_run_rows = conn.execute(
            f"SELECT run_id,trigger_id,status FROM runs WHERE trigger_id IN ({placeholders})",
            ids,
        ).fetchall()
        if existing_run_rows:
            return {
                "action": "blocked_existing_trigger_run",
                "existing_run_count": len(existing_run_rows),
                "writes_performed": False,
            }

        active = conn.execute(
            "SELECT run_id,trigger_id,status FROM runs WHERE lower(status) IN ("
            + ",".join("?" for _ in ACTIVE_RUN_STATES)
            + ") ORDER BY " + order_column + " DESC LIMIT 1",
            tuple(sorted(ACTIVE_RUN_STATES)),
        ).fetchone()
        if active:
            return {
                "action": "blocked_active_run",
                "active_run_id": active["run_id"],
                "active_trigger_id": active["trigger_id"],
                "active_status": active["status"],
                "run_id": run_id,
                "writes_performed": False,
            }

        checkpoints = {
            row["window"]: row["ts"]
            for row in conn.execute("SELECT window,ts FROM checkpoints")
        }
        notification_count = 0
        delegated_count = 0
        if "notifications" in tables:
            notification_count = conn.execute(
                "SELECT COUNT(DISTINCT finding_id) FROM notifications"
            ).fetchone()[0]
        if "delegated_tasks" in tables:
            delegated_count = conn.execute(
                "SELECT COUNT(DISTINCT finding_id) FROM delegated_tasks"
            ).fetchone()[0]

        links = [
            {
                "trigger_id": trigger_id,
                "cutoff_at": trigger_cutoff,
                "run_id": run_id,
                "role": "canonical" if trigger_id == canonical_trigger_id else "coalesced",
            }
            for trigger_id, trigger_cutoff in ordered
        ]
        return {
            "action": "ready",
            "run_id": run_id,
            "canonical_trigger_id": canonical_trigger_id,
            "cutoff_at": effective_cutoff,
            "trigger_count": len(ordered),
            "duplicate_message_count": len(triggers) - len(ordered),
            "coalesced_trigger_count": len(ordered) - 1,
            "trigger_links": links,
            "checkpoints": checkpoints,
            "side_effect_guard": {
                "key": "finding_id",
                "existing_notification_findings": notification_count,
                "existing_delegated_findings": delegated_count,
                "writes_performed": False,
            },
            "writes_performed": False,
        }
    finally:
        conn.close()


def apply_recovery_batch(
    state_db: str | Path,
    triggers: list[dict[str, int | str]],
    *,
    expected_run_id: str,
    cutoff_at: int | None = None,
) -> dict:
    """Atomically register a reviewed batch as one catch-up run.

    No findings, notifications, delegated tasks, or checkpoints are changed.
    """
    if not triggers:
        return {"action": "blocked_empty_batch", "writes_performed": False}
    unique: dict[str, int] = {}
    for item in triggers:
        trigger_id = item.get("trigger_id")
        cutoff = item.get("cutoff_at")
        if not isinstance(trigger_id, str) or not trigger_id.strip() or not isinstance(cutoff, int):
            return {"action": "blocked_invalid_trigger", "writes_performed": False}
        previous = unique.get(trigger_id)
        if previous is not None and previous != cutoff:
            return {"action": "blocked_cutoff_conflict", "trigger_id": trigger_id, "writes_performed": False}
        unique[trigger_id] = cutoff

    ordered = sorted(unique.items(), key=lambda item: (item[1], item[0]))
    canonical_trigger_id, latest_trigger_cutoff = ordered[-1]
    if cutoff_at is not None and cutoff_at < latest_trigger_cutoff:
        return {"action": "blocked_cutoff_before_trigger", "writes_performed": False}
    effective_cutoff = cutoff_at if cutoff_at is not None else latest_trigger_cutoff
    payload = json.dumps(
        {"triggers": ordered, "cutoff_at": effective_cutoff}, separators=(",", ":")
    )
    run_id = f"recovery-batch-{hashlib.sha256(payload.encode('utf-8')).hexdigest()[:20]}"
    if expected_run_id != run_id:
        return {"action": "blocked_plan_mismatch", "run_id": run_id, "writes_performed": False}

    db_path = Path(state_db).resolve()
    conn = sqlite3.connect(str(db_path), timeout=15, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("BEGIN IMMEDIATE")
        _ensure_compatible_schema(conn)
        unknown = _unknown_run(conn)
        if unknown:
            conn.rollback()
            return {'action': 'blocked_unknown_run_status', 'run_id': unknown['run_id'], 'writes_performed': False}
        ids = [trigger_id for trigger_id, _ in ordered]
        placeholders = ",".join("?" for _ in ids)
        existing = conn.execute(
            f"SELECT trigger_id,run_id,status,cutoff_at FROM triggers WHERE trigger_id IN ({placeholders})",
            ids,
        ).fetchall()
        if existing:
            if len(existing) != len(ids) or any(
                row["run_id"] != run_id or row["cutoff_at"] != unique[row["trigger_id"]]
                for row in existing
            ):
                conn.rollback()
                return {
                    "action": "blocked_existing_trigger",
                    "existing_trigger_count": len(existing),
                    "writes_performed": False,
                }
            run = conn.execute("SELECT status,cutoff_at FROM runs WHERE run_id=?", (run_id,)).fetchone()
            if not run or int(run["cutoff_at"]) != effective_cutoff:
                conn.rollback()
                return {"action": "blocked_existing_run_mismatch", "writes_performed": False}
            if run["status"] in TERMINAL_RUN_STATES or all(row["status"] == "processed" for row in existing):
                conn.rollback()
                return {"action": "already_processed", "run_id": run_id, "writes_performed": False}
            conn.commit()
            return {"action": "already_applied", "run_id": run_id, "trigger_count": len(ids), "writes_performed": False}

        existing_runs = conn.execute(
            f"SELECT run_id FROM runs WHERE trigger_id IN ({placeholders})",
            ids,
        ).fetchall()
        if existing_runs:
            conn.rollback()
            return {"action": "blocked_existing_trigger_run", "writes_performed": False}

        active = conn.execute(
            "SELECT run_id,trigger_id,status FROM runs WHERE lower(status) IN ("
            + ",".join("?" for _ in ACTIVE_RUN_STATES)
            + ") LIMIT 1",
            tuple(sorted(ACTIVE_RUN_STATES)),
        ).fetchone()
        if active:
            conn.rollback()
            return {
                "action": "blocked_active_run",
                "active_run_id": active["run_id"],
                "active_trigger_id": active["trigger_id"],
                "active_status": active["status"],
                "run_id": run_id,
                "writes_performed": False,
            }

        if conn.execute("SELECT 1 FROM runs WHERE run_id=?", (run_id,)).fetchone():
            conn.rollback()
            return {"action": "blocked_run_id_collision", "run_id": run_id, "writes_performed": False}

        now = int(time.time())
        run_columns = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
        run_values = {
            "run_id": run_id,
            "trigger_id": canonical_trigger_id,
            "status": "created",
            "cutoff_at": effective_cutoff,
            "started_at": now,
            "completed_at": None,
            "result_path": None,
            "error": None,
            "windows_json": "{}",
            "created_at": now,
            "updated_at": now,
        }
        columns = [name for name in run_values if name in run_columns]
        conn.execute(
            f"INSERT INTO runs ({','.join(columns)}) VALUES ({','.join('?' for _ in columns)})",
            tuple(run_values[name] for name in columns),
        )

        trigger_columns = {row[1] for row in conn.execute("PRAGMA table_info(triggers)")}
        trigger_links = []
        for trigger_id, trigger_cutoff in ordered:
            role = "canonical" if trigger_id == canonical_trigger_id else "coalesced"
            values = {
                "trigger_id": trigger_id,
                "run_id": run_id,
                "status": "delivered" if role == "canonical" else "coalesced",
                "cutoff_at": trigger_cutoff,
                "created_at": now,
                "updated_at": now,
            }
            columns = [name for name in values if name in trigger_columns]
            conn.execute(
                f"INSERT INTO triggers ({','.join(columns)}) VALUES ({','.join('?' for _ in columns)})",
                tuple(values[name] for name in columns),
            )
            trigger_links.append({"trigger_id": trigger_id, "run_id": run_id, "role": role})

        conn.commit()
        return {
            "action": "applied",
            "run_id": run_id,
            "canonical_trigger_id": canonical_trigger_id,
            "cutoff_at": effective_cutoff,
            "trigger_count": len(ids),
            "trigger_links": trigger_links,
            "writes_performed": True,
        }
    except Exception:
        if conn.in_transaction:
            conn.rollback()
        raise
    finally:
        conn.close()
"""Additive, retry-safe compatibility migration for the sandbox state store.

Historical columns are intentionally retained. New columns stay nullable so SQLite
can add them without rewriting or inventing values for existing findings/tasks.
"""
from __future__ import annotations

import json
import sqlite3
from typing import Any


LEGACY_COLUMNS = {
    "runs": {
        "run_id", "trigger_id", "status", "cutoff_at", "result_path",
        "created_at", "updated_at",
    },
    "findings": {
        "finding_id", "run_id", "dedup_key", "status", "category", "urgency",
        "title", "content", "source_ids", "metadata", "created_at", "updated_at",
    },
    "notifications": {
        "notification_id", "finding_id", "unified_notify_msg_id", "status",
        "sent_at", "deadline_at",
    },
    "delegated_tasks": {
        "task_id", "finding_id", "a2a_task_id", "target_profile", "capability",
        "status", "created_at", "updated_at",
    },
}

MODERN_COLUMNS = {
    "runs": {
        "run_id", "trigger_id", "status", "cutoff_at", "started_at",
        "completed_at", "result_path", "error", "windows_json",
    },
    "findings": {
        "finding_id", "run_id", "dedup_key", "window", "source",
        "source_event_id", "title", "urgency", "category", "status",
        "created_at", "updated_at", "payload_json",
    },
    "notifications": {
        "notification_id", "finding_id", "unified_notify_id", "status",
        "sent_at", "reply_at", "reply_text",
    },
    "delegated_tasks": {
        "task_id", "finding_id", "a2a_task_id", "target_profile", "capability",
        "status", "created_at", "completed_at", "result_json",
    },
}

ADDED_COLUMNS = {
    "runs": {
        "started_at": "INTEGER",
        "completed_at": "INTEGER",
        "error": "TEXT",
        "windows_json": "TEXT",
    },
    "findings": {
        "window": "TEXT",
        "source": "TEXT",
        "source_event_id": "TEXT",
        "payload_json": "TEXT",
    },
    "notifications": {
        "unified_notify_id": "TEXT",
        "reply_at": "INTEGER",
        "reply_text": "TEXT",
    },
    "delegated_tasks": {
        "completed_at": "INTEGER",
        "result_json": "TEXT",
    },
}


def _tables(conn: sqlite3.Connection) -> set[str]:
    return {
        str(row[0])
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        )
    }


def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {str(row[1]) for row in conn.execute(f'PRAGMA table_info("{table}")')}


def migrate_legacy_schema(conn: sqlite3.Connection) -> dict[str, Any]:
    """Expand recognized legacy tables; reject unknown shapes before any mutation.

    The routine never drops/renames tables or changes legacy columns. `checkpoints`
    and `triggers` are deliberately outside its migration set and remain untouched.
    """
    present = _tables(conn)
    actions: dict[str, dict[str, str]] = {}

    # Validate the whole known set before beginning DDL, so an unknown table shape
    # cannot leave a partially migrated database.
    for table, legacy in LEGACY_COLUMNS.items():
        if table not in present:
            continue
        actual = _columns(conn, table)
        modern = MODERN_COLUMNS[table]
        if modern <= actual:
            continue
        if not legacy <= actual:
            missing = sorted(legacy - actual)
            raise ValueError(f"Unsupported {table} schema; missing legacy columns: {missing}")
        additions = {name: sql_type for name, sql_type in ADDED_COLUMNS[table].items() if name not in actual}
        if additions:
            actions[table] = additions

    if not actions:
        return {"status": "unchanged", "added_columns": {}, "backfilled_rows": {}}

    owns_transaction = not conn.in_transaction
    if owns_transaction:
        conn.execute("BEGIN IMMEDIATE")
    added: dict[str, list[str]] = {}
    backfilled: dict[str, int] = {}
    try:
        for table, columns in actions.items():
            for name, sql_type in columns.items():
                conn.execute(f'ALTER TABLE "{table}" ADD COLUMN "{name}" {sql_type}')
            added[table] = list(columns)

        if "runs" in added:
            cur = conn.execute(
                "UPDATE runs SET started_at=created_at WHERE started_at IS NULL"
            )
            backfilled["runs.started_at"] = cur.rowcount
            cur = conn.execute(
                "UPDATE runs SET completed_at=updated_at "
                "WHERE completed_at IS NULL AND lower(status) IN "
                "('processed','committed','completed','partial','failed')"
            )
            backfilled["runs.completed_at"] = cur.rowcount
            legacy_windows = json.dumps(
                {"legacy": True, "details_available": False},
                separators=(",", ":"),
            )
            cur = conn.execute(
                "UPDATE runs SET windows_json=? WHERE windows_json IS NULL",
                (legacy_windows,),
            )
            backfilled["runs.windows_json"] = cur.rowcount

        if "notifications" in added:
            cur = conn.execute(
                "UPDATE notifications SET unified_notify_id=unified_notify_msg_id "
                "WHERE unified_notify_id IS NULL AND unified_notify_msg_id IS NOT NULL"
            )
            backfilled["notifications.unified_notify_id"] = cur.rowcount

        if "delegated_tasks" in added:
            cur = conn.execute(
                "UPDATE delegated_tasks SET completed_at=updated_at "
                "WHERE completed_at IS NULL AND lower(status) IN "
                "('completed','timeout','failed','cancelled')"
            )
            backfilled["delegated_tasks.completed_at"] = cur.rowcount

        if owns_transaction:
            conn.commit()
    except BaseException:
        if owns_transaction:
            conn.rollback()
        raise

    return {"status": "migrated", "added_columns": added, "backfilled_rows": backfilled}

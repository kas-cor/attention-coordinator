"""Checkpoint and run state management (SQLite)."""
import sqlite3
import re
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from src.config import CollectorConfig


class RunAlreadyProcessed(RuntimeError):
    """Raised when a trigger's collector run is already terminal."""


class RunAlreadyClaimed(RuntimeError):
    """Raised when an event is coalesced into another recovery run."""


class RunBusy(RuntimeError):
    """Another run owns the collection/checkpoint pipeline."""


def _assert_no_active_run(conn, exclude_run_id=None):
    row = conn.execute(
        "SELECT run_id FROM runs WHERE status IN "
        "('collecting','collected','analyzing','notifying','delegating') "
        "AND (? IS NULL OR run_id != ?) LIMIT 1",
        (exclude_run_id, exclude_run_id),
    ).fetchone()
    if row:
        raise RunBusy(f"active run {row['run_id']} blocks collection; retry after recovery")


SCHEMA = """
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS checkpoints (
    window TEXT PRIMARY KEY,
    ts INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    trigger_id TEXT,
    status TEXT NOT NULL,
    cutoff_at INTEGER NOT NULL,
    started_at INTEGER NOT NULL,
    completed_at INTEGER,
    result_path TEXT,
    result_sha256 TEXT,
    error TEXT,
    windows_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS findings (
    finding_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    dedup_key TEXT NOT NULL,
    window TEXT NOT NULL,
    source TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    title TEXT,
    urgency TEXT,
    category TEXT,
    status TEXT NOT NULL DEFAULT 'new',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    payload_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS notifications (
    notification_id TEXT PRIMARY KEY,
    finding_id TEXT NOT NULL REFERENCES findings(finding_id),
    unified_notify_id TEXT,
    status TEXT NOT NULL DEFAULT 'sent',
    sent_at INTEGER NOT NULL,
    reply_at INTEGER,
    reply_text TEXT
);

CREATE TABLE IF NOT EXISTS delegated_tasks (
    task_id TEXT PRIMARY KEY,
    finding_id TEXT NOT NULL REFERENCES findings(finding_id),
    a2a_task_id TEXT,
    target_profile TEXT,
    capability TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at INTEGER NOT NULL,
    completed_at INTEGER,
    result_json TEXT
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_source_id TEXT PRIMARY KEY,
    finding_id TEXT NOT NULL REFERENCES findings(finding_id),
    run_id TEXT NOT NULL REFERENCES runs(run_id),
    processed_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS triggers (
    trigger_id TEXT PRIMARY KEY,
    run_id TEXT,
    status TEXT NOT NULL,
    cutoff_at INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_findings_run ON findings(run_id);
CREATE INDEX IF NOT EXISTS idx_findings_dedup ON findings(dedup_key);
CREATE INDEX IF NOT EXISTS idx_notifications_finding ON notifications(finding_id);
CREATE INDEX IF NOT EXISTS idx_delegated_finding ON delegated_tasks(finding_id);
CREATE INDEX IF NOT EXISTS idx_processed_event ON processed_events(event_source_id);
"""


class CheckpointStore:
    """SQLite-backed checkpoint and run state store."""

    def __init__(self, config: CollectorConfig):
        self.config = config
        self.db_path = config.state_db
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self) -> None:
        with self._conn() as conn:
            conn.executescript(SCHEMA)
            conn.execute("BEGIN IMMEDIATE")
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
            trigger_columns = {row[1] for row in conn.execute("PRAGMA table_info(triggers)")}
            if "cutoff_at" not in trigger_columns:
                conn.execute("ALTER TABLE triggers ADD COLUMN cutoff_at INTEGER")

    @contextmanager
    def _conn(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # --- Checkpoints ---
    def get_checkpoint(self, window: str) -> int | None:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT ts FROM checkpoints WHERE window = ?", (window,)
            ).fetchone()
            return row["ts"] if row else None

    def set_checkpoint(self, window: str, ts: int) -> None:
        now = int(time.time())
        with self._conn() as conn:
            conn.execute(
                """
                INSERT INTO checkpoints (window, ts, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(window) DO UPDATE SET ts = excluded.ts, updated_at = excluded.updated_at
                """,
                (window, ts, now),
            )

    def get_all_checkpoints(self) -> dict[str, int]:
        with self._conn() as conn:
            rows = conn.execute("SELECT window, ts FROM checkpoints").fetchall()
            return {row["window"]: row["ts"] for row in rows}

    # --- Runs ---
    def create_run(
        self,
        run_id: str,
        trigger_id: str | None,
        cutoff_at: int,
        windows: dict[str, Any],
        *,
        checkpoints: dict[str, int] | None = None,
    ) -> str:
        """Create a run once per trigger, or return the active run to resume."""
        now = int(time.time())
        import json

        with self._conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            if checkpoints is not None:
                stored = {row["window"]: row["ts"] for row in conn.execute("SELECT window,ts FROM checkpoints")}
                if set(checkpoints) != {"hour", "day", "week"} or any(stored.get(key) != value for key, value in checkpoints.items()):
                    raise ValueError("checkpoint conflict: supplied checkpoints do not match database")
            trigger = None
            if trigger_id:
                trigger = conn.execute(
                    "SELECT trigger_id,run_id,status,cutoff_at FROM triggers WHERE trigger_id=?",
                    (trigger_id,),
                ).fetchone()
                if trigger and trigger["status"] in {"processed", "committed"}:
                    raise RunAlreadyProcessed(f"trigger {trigger_id} is already processed")
                if trigger and trigger["status"] == "coalesced":
                    raise RunAlreadyClaimed(
                        f"trigger {trigger_id} is coalesced into run {trigger['run_id']}"
                    )
                existing = None
                if trigger and trigger["run_id"]:
                    existing = conn.execute(
                        "SELECT * FROM runs WHERE run_id=?", (trigger["run_id"],)
                    ).fetchone()
                if existing is None:
                    existing = conn.execute(
                        "SELECT * FROM runs WHERE trigger_id=? ORDER BY started_at DESC LIMIT 1",
                        (trigger_id,),
                    ).fetchone()
                if existing:
                    if checkpoints is not None and existing["status"] == "collecting":
                        raise RunAlreadyClaimed(f"trigger {trigger_id} is already collecting")
                    if existing["status"] in {"collected", "analyzing", "notifying", "delegating"}:
                        raise RuntimeError(f"run {existing['run_id']} already collected; recollection is blocked")
                    if existing["status"] in {"committed", "completed", "processed", "cancelled"}:
                        raise RunAlreadyProcessed(f"trigger {trigger_id} is already processed")
                    if int(existing["cutoff_at"]) != int(cutoff_at):
                        raise ValueError(f"trigger {trigger_id} cutoff does not match existing run")
                    existing_id = existing["run_id"]
                    previous_windows = json.loads(existing["windows_json"])
                    if previous_windows and previous_windows != windows:
                        raise ValueError("resume windows do not match existing run")
                    if not previous_windows:
                        conn.execute(
                            "UPDATE runs SET windows_json=? WHERE run_id=?",
                            (json.dumps(windows), existing_id),
                        )
                    if trigger:
                        conn.execute(
                            "UPDATE triggers SET run_id=?,cutoff_at=?,updated_at=? WHERE trigger_id=?",
                            (existing_id, cutoff_at, now, trigger_id),
                        )
                    if checkpoints is not None:
                        if existing["status"] != "created":
                            raise RunAlreadyClaimed(f"run {existing_id} cannot be claimed")
                        _assert_no_active_run(conn, existing_id)
                        conn.execute("UPDATE runs SET status='collecting' WHERE run_id=?", (existing_id,))
                    return existing_id

            if checkpoints is not None:
                _assert_no_active_run(conn)
            run_columns = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
            values = {
                "run_id": run_id,
                "trigger_id": trigger_id,
                "status": "collecting" if checkpoints is not None else "created",
                "cutoff_at": cutoff_at,
                "started_at": now,
                "completed_at": None,
                "result_path": None,
                "error": None,
                "windows_json": json.dumps(windows),
                "created_at": now,
                "updated_at": now,
            }
            insert_columns = [name for name in values if name in run_columns]
            conn.execute(
                f"INSERT INTO runs ({','.join(insert_columns)}) VALUES ({','.join('?' for _ in insert_columns)})",
                tuple(values[name] for name in insert_columns),
            )
            if trigger_id:
                trigger_columns = {row[1] for row in conn.execute("PRAGMA table_info(triggers)")}
                trigger_values = {
                    "trigger_id": trigger_id,
                    "run_id": run_id,
                    "status": "accepted",
                    "cutoff_at": cutoff_at,
                    "created_at": now,
                    "updated_at": now,
                }
                if trigger:
                    conn.execute(
                        "UPDATE triggers SET run_id=?,cutoff_at=?,updated_at=? WHERE trigger_id=?",
                        (run_id, cutoff_at, now, trigger_id),
                    )
                else:
                    insert_columns = [name for name in trigger_values if name in trigger_columns]
                    conn.execute(
                        f"INSERT INTO triggers ({','.join(insert_columns)}) VALUES ({','.join('?' for _ in insert_columns)})",
                        tuple(trigger_values[name] for name in insert_columns),
                    )
            return run_id

    def update_run_status(
        self,
        run_id: str,
        status: str,
        result_path: str | None = None,
        error: str | None = None,
        result_sha256: str | None = None,
    ) -> None:
        now = int(time.time())
        with self._conn() as conn:
            if status == "collected":
                if not result_path or not isinstance(result_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", result_sha256):
                    raise ValueError("collected requires artifact path and SHA256")
                cursor = conn.execute(
                    "UPDATE runs SET status='collected',result_path=?,result_sha256=? "
                    "WHERE run_id=? AND status IN ('created','collecting') AND result_path IS NULL AND result_sha256 IS NULL",
                    (result_path, result_sha256, run_id),
                )
                if cursor.rowcount != 1:
                    raise ValueError("run cannot be collected again")
                return
            if status == "collecting":
                conn.execute("BEGIN IMMEDIATE")
                _assert_no_active_run(conn, run_id)
                cursor = conn.execute("UPDATE runs SET status='collecting' WHERE run_id=? AND status='created'", (run_id,))
                if cursor.rowcount != 1:
                    raise ValueError("run cannot be collected again")
                return
            if status in ("completed", "failed", "committed", "processed"):
                conn.execute(
                    """
                    UPDATE runs SET status = ?, completed_at = ?, result_path = COALESCE(?, result_path), error = ?
                    WHERE run_id = ?
                    """,
                    (status, now, result_path, error, run_id),
                )
            else:
                conn.execute(
                    "UPDATE runs SET status = ?, result_path = COALESCE(?, result_path) WHERE run_id = ?",
                    (status, result_path, run_id)
                )
            if status in ("committed", "processed"):
                conn.execute(
                    "UPDATE triggers SET status='processed',updated_at=? "
                    "WHERE run_id=?",
                    (now, run_id),
                )

    def get_run(self, run_id: str) -> dict | None:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM runs WHERE run_id = ?", (run_id,)
            ).fetchone()
            return dict(row) if row else None

    def get_run_by_trigger(self, trigger_id: str) -> dict | None:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM runs WHERE trigger_id = ? ORDER BY started_at DESC LIMIT 1",
                (trigger_id,),
            ).fetchone()
            return dict(row) if row else None

    # --- Findings ---
    def upsert_finding(self, finding: dict) -> None:
        now = int(time.time())
        import json
        with self._conn() as conn:
            conn.execute(
                """
                INSERT INTO findings (finding_id, run_id, dedup_key, window, source, source_event_id,
                                      title, urgency, category, status, created_at, updated_at, payload_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(finding_id) DO UPDATE SET
                    status = excluded.status,
                    urgency = excluded.urgency,
                    category = excluded.category,
                    updated_at = excluded.updated_at,
                    payload_json = excluded.payload_json
                """,
                (
                    finding["finding_id"],
                    finding["run_id"],
                    finding["dedup_key"],
                    finding["window"],
                    finding["source"],
                    finding["source_event_id"],
                    finding.get("title"),
                    finding.get("urgency"),
                    finding.get("category"),
                    finding.get("status", "new"),
                    finding.get("created_at", now),
                    now,
                    json.dumps(finding),
                ),
            )
            columns = {row[1] for row in conn.execute("PRAGMA table_info(findings)")}
            legacy = {
                "content": finding.get("content"),
                "source_ids": json.dumps(finding.get("source_ids", [])),
                "metadata": json.dumps(finding.get("metadata", {})),
            }
            fields = [name for name in legacy if name in columns]
            if fields:
                conn.execute(
                    "UPDATE findings SET " + ", ".join(f"{name}=?" for name in fields) + " WHERE finding_id=?",
                    tuple(legacy[name] for name in fields) + (finding["finding_id"],),
                )

    def get_open_findings(self) -> list[dict]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM findings WHERE status IN ('new', 'notified', 'pending_action', 'awaiting_reply')"
            ).fetchall()
            return [dict(row) for row in rows]

    def get_finding(self, finding_id: str) -> dict | None:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT * FROM findings WHERE finding_id = ?", (finding_id,)
            ).fetchone()
            return dict(row) if row else None

    # --- Notifications ---
    def record_notification(
        self, notification_id: str, finding_id: str, unified_notify_id: str | None
    ) -> None:
        now = int(time.time())
        with self._conn() as conn:
            conn.execute(
                """
                INSERT INTO notifications (notification_id, finding_id, unified_notify_id, status, sent_at)
                VALUES (?, ?, ?, 'sent', ?)
                """,
                (notification_id, finding_id, unified_notify_id, now),
            )
            columns = {row[1] for row in conn.execute("PRAGMA table_info(notifications)")}
            if "unified_notify_msg_id" in columns:
                conn.execute("UPDATE notifications SET unified_notify_msg_id=? WHERE notification_id=?", (unified_notify_id, notification_id))

    def record_reply(self, notification_id: str, reply_text: str) -> None:
        now = int(time.time())
        with self._conn() as conn:
            conn.execute(
                """
                UPDATE notifications SET status = 'replied', reply_at = ?, reply_text = ?
                WHERE notification_id = ?
                """,
                (now, reply_text, notification_id),
            )

    # --- Delegated Tasks ---
    def record_delegated_task(self, task: dict) -> None:
        now = int(time.time())
        import json
        with self._conn() as conn:
            columns = {row[1] for row in conn.execute("PRAGMA table_info(delegated_tasks)")}
            names = ["task_id", "finding_id", "a2a_task_id", "target_profile", "capability", "status", "created_at"]
            values = [task["task_id"], task["finding_id"], task.get("a2a_task_id"), task.get("target_profile"), task.get("capability"), task.get("status", "pending"), now]
            if "updated_at" in columns:
                names.append("updated_at")
                values.append(now)
            conn.execute(f"INSERT INTO delegated_tasks ({','.join(names)}) VALUES ({','.join('?' for _ in names)})", values)

    def update_task_status(self, task_id: str, status: str, result: dict | None = None) -> None:
        now = int(time.time())
        import json
        with self._conn() as conn:
            conn.execute(
                """
                UPDATE delegated_tasks SET status = ?, completed_at = ?, result_json = ?
                WHERE task_id = ?
                """,
                (status, now, json.dumps(result) if result is not None else None, task_id),
            )
            columns = {row[1] for row in conn.execute("PRAGMA table_info(delegated_tasks)")}
            if "updated_at" in columns:
                conn.execute("UPDATE delegated_tasks SET updated_at=? WHERE task_id=?", (now, task_id))

    # --- Processed Events ---
    def mark_event_processed(self, event_source_id: str, finding_id: str, run_id: str) -> bool:
        """Returns True if newly inserted, False if already existed."""
        now = int(time.time())
        with self._conn() as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO processed_events (event_source_id, finding_id, run_id, processed_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (event_source_id, finding_id, run_id, now),
                )
                return True
            except sqlite3.IntegrityError:
                return False

    def is_event_processed(self, event_source_id: str) -> bool:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT 1 FROM processed_events WHERE event_source_id = ?", (event_source_id,)
            ).fetchone()
            return row is not None
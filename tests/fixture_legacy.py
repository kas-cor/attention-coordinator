"""Synthetic pre-migration state; contains no copied runtime data."""
import sqlite3
from pathlib import Path


def create_legacy_database(path: Path) -> None:
    with sqlite3.connect(path) as conn:
        conn.executescript("""
            PRAGMA foreign_keys=ON;
            CREATE TABLE checkpoints (window TEXT PRIMARY KEY, ts INTEGER NOT NULL, updated_at INTEGER NOT NULL);
            CREATE TABLE triggers (trigger_id TEXT PRIMARY KEY, run_id TEXT, status TEXT NOT NULL, cutoff_at INTEGER, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL);
            CREATE TABLE runs (run_id TEXT PRIMARY KEY, trigger_id TEXT, status TEXT NOT NULL, cutoff_at INTEGER NOT NULL, result_path TEXT, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL);
            CREATE TABLE findings (finding_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(run_id), dedup_key TEXT NOT NULL, status TEXT NOT NULL, category TEXT, urgency TEXT, title TEXT, content TEXT, source_ids TEXT, metadata TEXT, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL);
            CREATE TABLE notifications (notification_id TEXT PRIMARY KEY, finding_id TEXT NOT NULL REFERENCES findings(finding_id), unified_notify_msg_id TEXT, status TEXT NOT NULL, sent_at INTEGER NOT NULL, deadline_at INTEGER);
            CREATE TABLE delegated_tasks (task_id TEXT PRIMARY KEY, finding_id TEXT NOT NULL REFERENCES findings(finding_id), a2a_task_id TEXT, target_profile TEXT, capability TEXT, status TEXT NOT NULL, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL);
        """)
        conn.executemany("INSERT INTO checkpoints VALUES (?, ?, ?)", [(w, 100, 110) for w in ('hour', 'day', 'week')])
        conn.execute("INSERT INTO triggers VALUES (?, ?, ?, ?, ?, ?)", ('legacy-trigger', 'legacy-run', 'processed', 100, 120, 130))
        conn.execute("INSERT INTO runs VALUES (?, ?, ?, ?, ?, ?, ?)", ('legacy-run', 'legacy-trigger', 'processed', 100, None, 120, 130))
        for i in range(6):
            finding_id = f'legacy-finding-{i}'
            conn.execute("INSERT INTO findings VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (finding_id, 'legacy-run', f'legacy-key-{i}', 'notified', 'info_only', 'low', 'Synthetic title', 'Synthetic evidence', '[\"synthetic\"]', '{\"synthetic\": true}', 120, 130))
            conn.execute("INSERT INTO notifications VALUES (?, ?, ?, ?, ?, ?)", (f'legacy-notification-{i}', finding_id, f'legacy-message-{i}', 'sent', 120, 140))
        for i in range(2):
            conn.execute("INSERT INTO delegated_tasks VALUES (?, ?, ?, ?, ?, ?, ?, ?)", (f'legacy-task-{i}', f'legacy-finding-{i}', f'legacy-a2a-{i}', 'synthetic-profile', 'analysis', 'completed', 120, 130))

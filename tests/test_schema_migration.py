import hashlib
import importlib.util
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from fixture_legacy import create_legacy_database

PLUGIN = Path(__file__).resolve().parents[1]

MIGRATION = PLUGIN / "src/schema_migration.py"
MIGRATION_RUNNER = PLUGIN / "migrate_state.py"


def load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Module unavailable: {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def copy_database(source: Path, destination: Path) -> None:
    src = sqlite3.connect(f"file:{source}?mode=ro", uri=True)
    dst = sqlite3.connect(destination)
    try:
        src.backup(dst, pages=256, sleep=0.01)
    finally:
        dst.close()
        src.close()


def snapshot(conn: sqlite3.Connection):
    result = {}
    names = [r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    )]
    for table in names:
        columns = [r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')]
        rows = [tuple(r) for r in conn.execute(f'SELECT * FROM "{table}" ORDER BY rowid')]
        result[table] = {"columns": columns, "rows": rows}
    return result


def projection_digest(table_snapshot):
    result = {}
    for table, value in table_snapshot.items():
        cols = value["columns"]
        rows = value["rows"]
        payload = json.dumps(
            [dict(zip(cols, row)) for row in rows], sort_keys=True, separators=(",", ":"), default=str
        )
        result[table] = {"count": len(rows), "sha256": hashlib.sha256(payload.encode()).hexdigest()}
    return result


class LegacySchemaMigrationTests(unittest.TestCase):
    def test_synthetic_legacy_migrates_additively_idempotently_and_restores(self):
        migration = load_module(MIGRATION, "sandbox_schema_migration").migrate_legacy_schema
        with tempfile.TemporaryDirectory(prefix="sandbox-ac-migration-") as td:
            scratch = Path(td)
            scratch.chmod(0o700)
            working = scratch / "working.db"
            rollback = scratch / "rollback.db"
            backup = scratch / "backup.db"
            create_legacy_database(backup)
            copy_database(backup, working)
            before_conn = sqlite3.connect(f"file:{backup}?mode=ro", uri=True)
            before = snapshot(before_conn)
            before_conn.close()

            conn = sqlite3.connect(working)
            conn.row_factory = sqlite3.Row
            first = migration(conn)
            second = migration(conn)
            after = snapshot(conn)
            self.assertEqual(first["status"], "migrated")
            self.assertEqual(second["status"], "unchanged")
            for table, original in before.items():
                current = after[table]
                self.assertTrue(set(original["columns"]).issubset(current["columns"]), table)
                old_indexes = [current["columns"].index(col) for col in original["columns"]]
                old_rows_after = [tuple(row[i] for i in old_indexes) for row in current["rows"]]
                self.assertEqual(original["rows"], old_rows_after, table)

            self.assertEqual(
                [tuple(r) for r in conn.execute("SELECT window,ts,updated_at FROM checkpoints ORDER BY window")],
                [("day", 100, 110), ("hour", 100, 110), ("week", 100, 110)],
            )
            run = dict(conn.execute("SELECT * FROM runs WHERE run_id='legacy-run'").fetchone())
            self.assertEqual(run["status"], "processed")
            self.assertEqual(run["started_at"], run["created_at"])
            self.assertEqual(run["completed_at"], run["updated_at"])
            self.assertTrue(json.loads(run["windows_json"])["legacy"])
            self.assertEqual(conn.execute("SELECT count(*) FROM triggers").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT count(*) FROM findings").fetchone()[0], 6)
            self.assertEqual(conn.execute("SELECT count(*) FROM notifications").fetchone()[0], 6)
            self.assertEqual(conn.execute("SELECT count(*) FROM delegated_tasks").fetchone()[0], 2)
            self.assertEqual(conn.execute("PRAGMA quick_check").fetchone()[0], "ok")
            self.assertEqual(list(conn.execute("PRAGMA foreign_key_check")), [])
            conn.close()

            copy_database(backup, rollback)
            restored = sqlite3.connect(f"file:{rollback}?mode=ro", uri=True)
            self.assertEqual(projection_digest(before), projection_digest(snapshot(restored)))
            self.assertEqual(restored.execute("PRAGMA quick_check").fetchone()[0], "ok")
            restored.close()

    def test_migration_runner_is_repeatable_on_backup_copy(self):
        runner = load_module(MIGRATION_RUNNER, "sandbox_migration_runner").migrate_target
        with tempfile.TemporaryDirectory(prefix="sandbox-ac-runner-") as td:
            working = Path(td) / "working.db"
            backup = Path(td) / "backup.db"
            create_legacy_database(backup)
            copy_database(backup, working)
            first = runner(working, backup)
            second = runner(working, backup)
            self.assertEqual(first["status"], "migrated")
            self.assertTrue(first["original_rows_preserved"])
            self.assertEqual(first["quick_check"], "ok")
            self.assertEqual(second["status"], "unchanged")
            self.assertEqual(second["quick_check"], "ok")

    def test_unknown_legacy_shape_fails_closed_without_mutating(self):
        migration = load_module(MIGRATION, "sandbox_schema_migration").migrate_legacy_schema
        with tempfile.TemporaryDirectory(prefix="sandbox-ac-unknown-schema-") as td:
            db = Path(td) / "unknown.db"
            conn = sqlite3.connect(db)
            conn.execute("CREATE TABLE runs (run_id TEXT PRIMARY KEY, status TEXT)")
            before = snapshot(conn)
            with self.assertRaises((ValueError, RuntimeError)):
                migration(conn)
            self.assertEqual(before, snapshot(conn))
            conn.close()

    def test_migration_can_be_rolled_back_by_caller(self):
        migration = load_module(MIGRATION, "sandbox_schema_migration").migrate_legacy_schema
        with tempfile.TemporaryDirectory(prefix="sandbox-ac-transaction-") as td:
            db = Path(td) / "legacy.db"
            create_legacy_database(db)
            with sqlite3.connect(db) as conn:
                before = snapshot(conn)
                conn.execute("BEGIN")
                self.assertEqual(migration(conn)["status"], "migrated")
                conn.rollback()
                self.assertEqual(snapshot(conn), before)


if __name__ == "__main__":
    unittest.main(verbosity=2)

#!/usr/bin/env python3
"""Apply the profile-local additive SQLite migration, never run collection."""
from __future__ import annotations

import argparse
import importlib.util
import json
import pathlib
import sqlite3
import stat
import sys
from urllib.parse import quote

PLUGIN_DIR = pathlib.Path(__file__).resolve().parent
EXPECTED_DB = PLUGIN_DIR / "state.db"


def _load_migration():
    path = PLUGIN_DIR / "src" / "schema_migration.py"
    spec = importlib.util.spec_from_file_location("sandbox_schema_migration", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Cannot load migration helper: {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.migrate_legacy_schema


def _connect_readonly(path: pathlib.Path) -> sqlite3.Connection:
    return sqlite3.connect(f"file:{quote(str(path))}?mode=ro", uri=True, timeout=30)


def _read_snapshot(path: pathlib.Path) -> tuple[dict[str, list[str]], dict[str, list[tuple]], str, list[tuple]]:
    conn = _connect_readonly(path)
    try:
        tables = [r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )]
        columns: dict[str, list[str]] = {}
        rows: dict[str, list[tuple]] = {}
        for table in tables:
            cols = [r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')]
            columns[table] = cols
            rows[table] = [tuple(r) for r in conn.execute(f'SELECT * FROM "{table}" ORDER BY rowid')]
        quick = conn.execute("PRAGMA quick_check").fetchone()[0]
        fk = list(conn.execute("PRAGMA foreign_key_check"))
        return columns, rows, quick, fk
    finally:
        conn.close()


def _old_projection(columns: dict[str, list[str]], rows: dict[str, list[tuple]]) -> dict[str, list[tuple]]:
    return {table: [tuple(row) for row in rows[table]] for table in columns}


def _project_after(
    original_columns: dict[str, list[str]],
    current_columns: dict[str, list[str]],
    current_rows: dict[str, list[tuple]],
) -> dict[str, list[tuple]]:
    projected: dict[str, list[tuple]] = {}
    for table, old_cols in original_columns.items():
        if table not in current_columns or not set(old_cols).issubset(current_columns[table]):
            raise RuntimeError(f"Original columns missing after migration: {table}")
        indexes = [current_columns[table].index(column) for column in old_cols]
        projected[table] = [tuple(row[index] for index in indexes) for row in current_rows[table]]
    return projected


def _check_no_collector_process() -> None:
    proc_root = pathlib.Path("/proc")
    if not proc_root.exists():
        return
    for proc in proc_root.iterdir():
        if not proc.name.isdigit() or int(proc.name) == __import__("os").getpid():
            continue
        try:
            command = (proc / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="ignore")
        except OSError:
            continue
        if str(PLUGIN_DIR / "collect.py") in command:
            raise RuntimeError(f"Collector process is active (pid {proc.name}); migration refused")


def migrate_target(database: pathlib.Path, backup: pathlib.Path, *, apply_live: bool = False) -> dict:
    database = database.resolve()
    backup = backup.resolve()
    expected = EXPECTED_DB.resolve()
    if database == expected and not apply_live:
        raise ValueError("Live target requires the explicit --apply-live flag")
    if database != expected and apply_live:
        raise ValueError("--apply-live is valid only for the exact sandbox plugin state.db")
    if not database.is_file() or not backup.is_file() or database == backup:
        raise ValueError("Database/backup must be distinct existing files")
    if apply_live:
        _check_no_collector_process()
        backup_dir = backup.parent
        if stat.S_IMODE(backup_dir.stat().st_mode) != 0o700 or stat.S_IMODE(backup.stat().st_mode) != 0o600:
            raise ValueError("Live backup directory/file permissions must be 0700/0600")

    original_columns, original_rows, backup_check, backup_fk = _read_snapshot(backup)
    if backup_check != "ok" or backup_fk:
        raise RuntimeError("Backup failed integrity/foreign-key verification")
    before_columns, before_rows, before_check, before_fk = _read_snapshot(database)
    if before_check != "ok" or before_fk:
        raise RuntimeError("Target failed pre-migration integrity/foreign-key verification")
    if set(original_columns) != set(before_columns):
        raise RuntimeError("Target table set differs from the verified backup")
    if _old_projection(original_columns, original_rows) != _project_after(
        original_columns, before_columns, before_rows
    ):
        raise RuntimeError("Target rows differ from the verified backup; refusing to migrate")

    migrate_legacy_schema = _load_migration()
    conn = sqlite3.connect(database, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("BEGIN IMMEDIATE")
        result = migrate_legacy_schema(conn)
        current_columns = {
            table: [r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')]
            for table in original_columns
        }
        current_rows = {
            table: [tuple(r) for r in conn.execute(f'SELECT * FROM "{table}" ORDER BY rowid')]
            for table in original_columns
        }
        if _project_after(original_columns, current_columns, current_rows) != _old_projection(original_columns, original_rows):
            raise RuntimeError("An original row or column value changed; rolling back")
        if conn.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise RuntimeError("Post-migration quick_check failed; rolling back")
        if list(conn.execute("PRAGMA foreign_key_check")):
            raise RuntimeError("Post-migration foreign_key_check failed; rolling back")
        if conn.execute("SELECT count(*) FROM checkpoints").fetchone()[0] != 3:
            raise RuntimeError("Expected exactly three checkpoints; rolling back")
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()

    post_columns, post_rows, post_check, post_fk = _read_snapshot(database)
    if post_check != "ok" or post_fk:
        raise RuntimeError("Post-commit integrity verification failed; keep backup and stop")
    if _project_after(original_columns, post_columns, post_rows) != _old_projection(original_columns, original_rows):
        raise RuntimeError("Post-commit original-row readback mismatch; keep backup and stop")
    return {
        "status": result["status"],
        "added_columns": result["added_columns"],
        "backfilled_rows": result["backfilled_rows"],
        "quick_check": post_check,
        "foreign_key_violations": len(post_fk),
        "original_rows_preserved": True,
        "table_counts": {table: len(rows) for table, rows in post_rows.items()},
        "target": str(database),
        "backup": str(backup),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True)
    parser.add_argument("--backup", required=True)
    parser.add_argument("--apply-live", action="store_true")
    args = parser.parse_args()
    try:
        result = migrate_target(pathlib.Path(args.database), pathlib.Path(args.backup), apply_live=args.apply_live)
    except Exception as exc:
        print(json.dumps({"status": "blocked", "error": str(exc)}), file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

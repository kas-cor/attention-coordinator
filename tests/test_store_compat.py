# pyright: reportMissingImports=false, reportAttributeAccessIssue=false, reportArgumentType=false, reportOptionalSubscript=false

import json
import sqlite3
import sys
import tempfile
import types
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from fixture_legacy import create_legacy_database

PLUGIN = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(PLUGIN))

# This state-store suite exercises SQLite behavior without installing runtime dependencies.
try:
    import pydantic_settings  # noqa: F401
except ModuleNotFoundError:
    import pydantic
    stub = types.ModuleType("pydantic_settings")
    stub.BaseSettings = pydantic.BaseModel
    stub.SettingsConfigDict = lambda **kwargs: {}
    sys.modules["pydantic_settings"] = stub

from src.checkpoints import CheckpointStore  # noqa: E402
import src.config as config_module  # noqa: E402
from src.schema_migration import migrate_legacy_schema  # noqa: E402
from src.config import (
    CollectorConfig,
    EXPECTED_ARTIFACTS_DIR,
    EXPECTED_STATE_DB,
    load_profile_runtime_config,
)  # noqa: E402  # type: ignore[import-not-found]


class LegacyStoreCompatibilityTests(unittest.TestCase):
    def test_reads_legacy_rows_and_writes_dual_compatible_records(self):
        with tempfile.TemporaryDirectory(prefix="sandbox-ac-store-") as td:
            working = Path(td) / "working.db"
            create_legacy_database(working)
            with sqlite3.connect(working) as conn:
                migrate_legacy_schema(conn)
            store = CheckpointStore(SimpleNamespace(state_db=working))
            self.assertEqual(store.get_all_checkpoints(), {
                "hour": 100, "day": 100, "week": 100,
            })
            legacy_run = store.get_run_by_trigger("legacy-trigger")
            self.assertEqual(legacy_run["status"], "processed")
            self.assertEqual(legacy_run["created_at"], 120)
            self.assertEqual(legacy_run["updated_at"], 130)

            conn = sqlite3.connect(working)
            conn.row_factory = sqlite3.Row
            legacy_finding_id = conn.execute(
                "SELECT finding_id FROM findings WHERE status='notified' ORDER BY finding_id LIMIT 1"
            ).fetchone()[0]
            self.assertEqual(conn.execute(
                "SELECT count(*) FROM notifications WHERE unified_notify_id=unified_notify_msg_id"
            ).fetchone()[0], 6)
            self.assertEqual(conn.execute(
                "SELECT count(*) FROM delegated_tasks WHERE completed_at=updated_at"
            ).fetchone()[0], 2)
            conn.close()
            self.assertIn(legacy_finding_id, {row["finding_id"] for row in store.get_open_findings()})
            legacy_finding = store.get_finding(legacy_finding_id)
            self.assertEqual(legacy_finding["content"], "Synthetic evidence")
            self.assertEqual(json.loads(legacy_finding["source_ids"]), ["synthetic"])
            self.assertEqual(json.loads(legacy_finding["metadata"]), {"synthetic": True})

            store.create_run("run-fixture", "trigger-fixture", 1795640461, {"hour": {"status": "ready"}})
            store.update_run_status("run-fixture", "collecting")
            store.update_run_status("run-fixture", "completed", result_path="fixture.json")
            new_run = store.get_run_by_trigger("trigger-fixture")
            self.assertEqual(new_run["status"], "completed")
            self.assertEqual(new_run["result_path"], "fixture.json")
            self.assertEqual(new_run["started_at"], new_run["created_at"])
            self.assertEqual(new_run["completed_at"], new_run["updated_at"])
            self.assertEqual(json.loads(new_run["windows_json"])["hour"]["status"], "ready")

            finding = {
                "finding_id": "finding-fixture", "run_id": "run-fixture",
                "dedup_key": "fixture:event1", "window": "hour",
                "source": "hermes_sessions", "source_event_id": "fixture:event1",
                "title": "Fixture finding", "content": "Fixture evidence",
                "source_ids": ["fixture:event1"], "metadata": {"window": "hour"},
                "urgency": "low", "category": "info_only", "status": "awaiting_reply",
                "created_at": 1795640461,
            }
            store.upsert_finding(finding)
            found = store.get_finding("finding-fixture")
            self.assertEqual(found["content"], "Fixture evidence")
            self.assertEqual(json.loads(found["source_ids"]), ["fixture:event1"])
            self.assertEqual(json.loads(found["metadata"])["window"], "hour")
            self.assertEqual(json.loads(found["payload_json"])["source_event_id"], "fixture:event1")
            self.assertIn("finding-fixture", {row["finding_id"] for row in store.get_open_findings()})

            store.record_notification("notification-fixture", "finding-fixture", "nfixture")
            store.record_reply("notification-fixture", "fixture reply")
            conn = sqlite3.connect(working)
            conn.row_factory = sqlite3.Row
            notification = dict(conn.execute(
                "SELECT * FROM notifications WHERE notification_id='notification-fixture'"
            ).fetchone())
            self.assertEqual(notification["unified_notify_msg_id"], "nfixture")
            self.assertEqual(notification["unified_notify_id"], "nfixture")
            self.assertEqual(notification["reply_text"], "fixture reply")
            conn.close()

            store.record_delegated_task({
                "task_id": "task-fixture", "finding_id": "finding-fixture",
                "a2a_task_id": "a2a-fixture", "target_profile": "infra-ops",
                "capability": "analysis", "status": "pending",
            })
            store.update_task_status("task-fixture", "completed", {"ok": True})
            conn = sqlite3.connect(working)
            conn.row_factory = sqlite3.Row
            task = dict(conn.execute(
                "SELECT * FROM delegated_tasks WHERE task_id='task-fixture'"
            ).fetchone())
            self.assertEqual(task["status"], "completed")
            self.assertEqual(task["updated_at"], task["completed_at"])
            self.assertEqual(json.loads(task["result_json"]), {"ok": True})
            self.assertGreater(task["created_at"], 0)
            self.assertEqual(conn.execute("PRAGMA quick_check").fetchone()[0], "ok")
            self.assertEqual(list(conn.execute("PRAGMA foreign_key_check")), [])
            conn.close()

    def test_new_schema_store_path_remains_compatible(self):
        with tempfile.TemporaryDirectory(prefix="sandbox-ac-modern-store-") as td:
            working = Path(td) / "modern.db"
            store = CheckpointStore(SimpleNamespace(state_db=working))
            for window in ("hour", "day", "week"):
                store.set_checkpoint(window, 1795640461)
            store.create_run("modern-run", "modern-trigger", 1795640461, {"hour": {"status": "ready"}})
            store.update_run_status("modern-run", "completed", result_path="modern.json")
            finding = {
                "finding_id": "modern-finding", "run_id": "modern-run",
                "dedup_key": "modern:event", "window": "hour", "source": "gmail",
                "source_event_id": "modern:event", "title": "Modern fixture",
                "urgency": "low", "category": "info_only", "status": "new",
            }
            store.upsert_finding(finding)
            store.record_notification("modern-notification", "modern-finding", "nmodern")
            store.record_delegated_task({"task_id": "modern-task", "finding_id": "modern-finding", "status": "pending"})
            store.update_task_status("modern-task", "completed", {"ok": True})
            self.assertEqual(store.get_all_checkpoints(), {
                "hour": 1795640461, "day": 1795640461, "week": 1795640461,
            })
            self.assertEqual(store.get_run_by_trigger("modern-trigger")["status"], "completed")
            conn = sqlite3.connect(working)
            cols = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
            self.assertNotIn("created_at", cols)
            self.assertEqual(conn.execute("PRAGMA quick_check").fetchone()[0], "ok")
            conn.close()


class ProfileBindingTests(unittest.TestCase):
    def test_paths_are_exact_and_missing_or_other_db_is_rejected(self):
        config = CollectorConfig(state_db=EXPECTED_STATE_DB, artifacts_dir=EXPECTED_ARTIFACTS_DIR)
        self.assertEqual(config.state_db, PLUGIN / "state.db")
        self.assertEqual(config.artifacts_dir, PLUGIN / "artifacts")
        with tempfile.TemporaryDirectory(prefix="sandbox-ac-config-") as td:
            path = Path(td) / "config.yaml"
            path.write_text(f"state_db: {EXPECTED_STATE_DB}\nartifacts_dir: {EXPECTED_ARTIFACTS_DIR}\ncollector_script: {PLUGIN / 'collect.py'}\nmax_catchup_seconds:\ncollection_activation: hold\n", encoding="utf-8")
            with patch.object(config_module, "PROFILE_CONFIG_PATH", path):
                saved = load_profile_runtime_config()
                path.write_text(path.read_text(encoding="utf-8") + "state_db: /wrong/state.db\n", encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "Duplicate"):
                    load_profile_runtime_config()
                path.write_text(f"state_db: /wrong/state.db\nartifacts_dir: {EXPECTED_ARTIFACTS_DIR}\ncollector_script: {PLUGIN / 'collect.py'}\n", encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "state_db"):
                    load_profile_runtime_config()
                path.unlink()
                with self.assertRaisesRegex(ValueError, "missing"):
                    load_profile_runtime_config()
        self.assertEqual(saved["state_db"], PLUGIN / "state.db")
        self.assertEqual(saved["artifacts_dir"], PLUGIN / "artifacts")
        self.assertEqual(saved["collector_script"], PLUGIN / "collect.py")
        self.assertIsNone(saved["max_catchup_seconds"])
        self.assertEqual(saved["collection_activation"], "hold")
        with self.assertRaises(Exception):
            CollectorConfig(artifacts_dir=EXPECTED_ARTIFACTS_DIR)
        with self.assertRaises(Exception):
            CollectorConfig(
                state_db=Path("/home/example/.hermes/profiles/attention-coordinator/state.db"),
                artifacts_dir=EXPECTED_ARTIFACTS_DIR,
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)

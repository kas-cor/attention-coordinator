import importlib.util
import unittest
from pathlib import Path

PLUGIN = Path(__file__).resolve().parents[1]
GATE_FILE = PLUGIN / "src/activation_gate.py"


def load_gate():
    spec = importlib.util.spec_from_file_location("sandbox_activation_gate", GATE_FILE)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Activation gate unavailable: {GATE_FILE}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class StaleWindowGateTests(unittest.TestCase):
    def test_no_boundary_fails_closed_for_current_checkpoints(self):
        allowed, reason = load_gate().check_collection_gate(
            activation_requested=True,
            max_catchup_seconds=None,
            cutoff_at=1795644058,
            checkpoints={"hour": 1794538831, "day": 1794538831, "week": 1794538831},
        )
        self.assertFalse(allowed)
        self.assertIn("boundary", reason.lower())

    def test_missing_activation_flag_fails_closed(self):
        allowed, reason = load_gate().check_collection_gate(
            activation_requested=False,
            max_catchup_seconds=1209600,
            cutoff_at=1795644058,
            checkpoints={"hour": 1794538831, "day": 1794538831, "week": 1794538831},
        )
        self.assertFalse(allowed)
        self.assertIn("activation", reason.lower())

    def test_gap_larger_than_fixture_boundary_fails_closed(self):
        allowed, reason = load_gate().check_collection_gate(
            activation_requested=True,
            max_catchup_seconds=604800,
            cutoff_at=1795644058,
            checkpoints={"hour": 1794538831, "day": 1794538831, "week": 1794538831},
        )
        self.assertFalse(allowed)
        self.assertIn("stale window hour", reason)

    def test_fixture_boundary_allows_only_with_explicit_activation(self):
        allowed, reason = load_gate().check_collection_gate(
            activation_requested=True,
            max_catchup_seconds=1209600,
            cutoff_at=1795644058,
            checkpoints={"hour": 1794538831, "day": 1794538831, "week": 1794538831},
        )
        self.assertTrue(allowed, reason)

    def test_missing_or_future_checkpoint_fails_closed(self):
        for checkpoints in (
            {"hour": 1794538831, "day": 1794538831},
            {"hour": 1795644059, "day": 1794538831, "week": 1794538831},
            {"hour": True, "day": 1794538831, "week": 1794538831},
        ):
            with self.subTest(checkpoints=checkpoints):
                allowed, _ = load_gate().check_collection_gate(
                    activation_requested=True,
                    max_catchup_seconds=1209600,
                    cutoff_at=1795644058,
                    checkpoints=checkpoints,
                )
                self.assertFalse(allowed)

    def test_saved_profile_hold_cannot_be_overridden_by_cli_boundary(self):
        allowed, reason = load_gate().check_saved_profile_gate(
            activation_requested=True,
            saved_activation="hold",
            saved_max_catchup_seconds=None,
            cli_max_catchup_seconds=1209600,
            cutoff_at=1795644058,
            checkpoints={"hour": 1794538831, "day": 1794538831, "week": 1794538831},
        )
        self.assertFalse(allowed)
        self.assertIn("profile config", reason.lower())

    def test_cli_cannot_widen_saved_boundary(self):
        allowed, reason = load_gate().check_saved_profile_gate(
            activation_requested=True,
            saved_activation="enabled",
            saved_max_catchup_seconds=604800,
            cli_max_catchup_seconds=1209600,
            cutoff_at=1795644058,
            checkpoints={"hour": 1794538831, "day": 1794538831, "week": 1794538831},
        )
        self.assertFalse(allowed)
        self.assertIn("does not match", reason.lower())


if __name__ == "__main__":
    unittest.main(verbosity=2)

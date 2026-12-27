#!/usr/bin/env python3
"""Dry-run or claim an attention-coordinator recovery.

Batch planning is read-only. This tool never invokes Gmail, sends notifications,
delegates work, or advances checkpoints.
"""
import argparse
import importlib.util
import json
from pathlib import Path

_recovery_path = Path(__file__).resolve().parent / "src" / "recovery.py"
_spec = importlib.util.spec_from_file_location("attention_recovery", _recovery_path)
if _spec is None or _spec.loader is None:
    raise RuntimeError(f"cannot load recovery helper: {_recovery_path}")
_recovery_module = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_recovery_module)
claim_recovery = _recovery_module.claim_recovery
apply_recovery_batch = _recovery_module.apply_recovery_batch
plan_recovery_batch = _recovery_module.plan_recovery_batch


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-db", required=True, type=Path)
    parser.add_argument("--trigger-id")
    parser.add_argument("--cutoff-at", type=int)
    parser.add_argument(
        "--trigger-batch-file",
        type=Path,
        help="JSON array of {trigger_id, cutoff_at}; dry-run unless explicitly applied",
    )
    parser.add_argument("--expected-run-id", help="run_id from a reviewed batch dry-run")
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Apply a reviewed single-trigger or batch recovery plan",
    )
    args = parser.parse_args()

    if args.trigger_batch_file:
        if args.trigger_id:
            parser.error("use either --trigger-batch-file or the single-trigger arguments")
        if args.apply and not args.expected_run_id:
            parser.error("batch --apply requires --expected-run-id from the reviewed dry-run")
        if not args.apply and args.expected_run_id:
            parser.error("--expected-run-id is valid only with --apply")
        batch = json.loads(args.trigger_batch_file.read_text(encoding="utf-8"))
        if args.apply:
            result = apply_recovery_batch(
                args.state_db,
                batch,
                expected_run_id=args.expected_run_id,
                cutoff_at=args.cutoff_at,
            )
            result["mode"] = "apply"
            result["next_step"] = (
                "run collector once using canonical_trigger_id and this run_id"
                if result["action"] in {"applied", "already_applied"}
                else "stop; no collector or external side effects were started"
            )
        else:
            result = plan_recovery_batch(
                args.state_db, batch, cutoff_at=args.cutoff_at
            )
            result["mode"] = "dry-run"
            result["next_step"] = "review trigger links and run_id before applying"
    else:
        if args.expected_run_id:
            parser.error("--expected-run-id is only valid with --trigger-batch-file")
        if not args.trigger_id or args.cutoff_at is None:
            parser.error("single-trigger recovery requires --trigger-id and --cutoff-at")
        result = claim_recovery(
            args.state_db,
            args.trigger_id,
            args.cutoff_at,
            dry_run=not args.apply,
        )
        result["mode"] = "apply" if args.apply else "dry-run"
        result["next_step"] = (
            "resume existing run only if action=resume"
            if result["action"] == "resume"
            else "stop; do not launch collector"
        )

    print(json.dumps(result, sort_keys=True))
    return 0 if result["action"] in {"ready", "resume", "already_processed", "applied", "already_applied"} else 2


if __name__ == "__main__":
    raise SystemExit(main())

"""Main collector entrypoint."""
import argparse
import hashlib
import json
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from src.config import CollectorConfig, RunConfig, load_profile_runtime_config
from src.activation_gate import check_saved_profile_gate, REQUIRED_WINDOWS
from src.checkpoints import CheckpointStore, RunAlreadyClaimed, RunAlreadyProcessed, RunBusy
from src.intervals import compute_windows, bootstrap_checkpoints
from src.gmail_adapter import GmailAdapter
from src.sessions_adapter import SessionsAdapter
from src.schema import CollectorOutput, WindowInfo, SourceStatus, Event, validate_output
from src.artifacts import ArtifactManager


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Attention Coordinator Collector")
    parser.add_argument("--cutoff-at", type=int, required=True, help="Unix timestamp cutoff")
    parser.add_argument("--checkpoints-json", type=str, required=True, help='JSON: {"hour": ts, "day": ts, "week": ts}')
    parser.add_argument("--exclude-profiles", type=str, default="[]", help='JSON array of profile names to exclude')
    parser.add_argument("--profiles-root", type=str, help="Root directory of Hermes profiles")
    parser.add_argument("--state-db", type=str, help="Plugin-owned state database path")
    parser.add_argument("--artifacts-dir", type=str, help="Plugin-owned large-payload directory")
    parser.add_argument("--trigger-id", type=str, help="Trigger ID from cron")
    parser.add_argument("--run-id", type=str, help="Run ID (generated if not provided)")
    parser.add_argument("--coordinator-profile", type=str, default="sentinel-coordinator", help="Coordinator profile ID")
    parser.add_argument("--bootstrap-policy", type=str, choices=["lookback", "from_now"], default="lookback")
    parser.add_argument("--out-json", type=str, default="-", help="Output file (- for stdout)")
    parser.add_argument("--dry-run", action="store_true", help="Print plan without collecting")
    parser.add_argument("--activate-collection", action="store_true")
    parser.add_argument("--max-catchup-seconds", type=int)
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    try:
        saved = load_profile_runtime_config()
        checkpoints = json.loads(args.checkpoints_json)
        if not isinstance(checkpoints, dict) or set(checkpoints) != set(REQUIRED_WINDOWS):
            raise ValueError("exactly hour, day and week checkpoints are required")
        allowed, reason = check_saved_profile_gate(
            activation_requested=args.activate_collection,
            saved_activation=saved["collection_activation"],
            saved_max_catchup_seconds=saved["max_catchup_seconds"],
            cli_max_catchup_seconds=args.max_catchup_seconds,
            cutoff_at=args.cutoff_at, checkpoints=checkpoints,
        )
        if not allowed:
            raise ValueError(reason)
        values = {"state_db": args.state_db or saved["state_db"],
                  "artifacts_dir": args.artifacts_dir or saved["artifacts_dir"],
                  "bootstrap_policy": args.bootstrap_policy}
        if args.profiles_root:
            values["profiles_root"] = args.profiles_root
        config = CollectorConfig(**values)
        exclude_profiles = json.loads(args.exclude_profiles)
        if not isinstance(exclude_profiles, list) or not all(isinstance(x, str) for x in exclude_profiles):
            raise ValueError("exclude-profiles must be an array of strings")
    except (ValueError, OSError) as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1

    # Generate run_id
    run_id = args.run_id or f"run-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:6]}"

    # Compute windows
    window_specs = compute_windows(args.cutoff_at, checkpoints, args.bootstrap_policy)

    if args.dry_run:
        print(json.dumps({
            "run_id": run_id,
            "cutoff_at": args.cutoff_at,
            "checkpoints": checkpoints,
            "windows": {w: spec.to_dict() for w, spec in window_specs.items()},
        }, indent=2))
        return 0

    store = CheckpointStore(config)

    # Create or resume the trigger's unique run record.
    windows_json = {w: spec.to_dict() for w, spec in window_specs.items()}
    try:
        run_id = store.create_run(run_id, args.trigger_id, args.cutoff_at, windows_json, checkpoints=checkpoints)
    except RunBusy as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 1
    except RunAlreadyClaimed:
        result = {"status": "coalesced", "trigger_id": args.trigger_id}
        if args.out_json == "-":
            print(json.dumps(result))
        else:
            Path(args.out_json).write_text(json.dumps(result), encoding="utf-8")
        return 0
    except RunAlreadyProcessed:
        result = {"status": "already_processed", "trigger_id": args.trigger_id}
        if args.out_json == "-":
            print(json.dumps(result))
        else:
            Path(args.out_json).write_text(json.dumps(result), encoding="utf-8")
        return 0

    # Collect from sources
    all_events = []
    all_sources = []
    ready_windows = {w: spec for w, spec in window_specs.items() if spec.status.value == "ready"}

    # Gmail
    gmail_adapter = GmailAdapter(config)
    gmail_events, gmail_status = gmail_adapter.collect(RunConfig(
        cutoff_at=args.cutoff_at,
        checkpoints=checkpoints,
        exclude_profiles=exclude_profiles,
        trigger_id=args.trigger_id,
        run_id=run_id,
    ), window_specs)
    all_events.extend(gmail_events)
    all_sources.append(SourceStatus(**gmail_status))

    # Sessions
    sessions_adapter = SessionsAdapter(config)
    session_events, session_status = sessions_adapter.collect(RunConfig(
        cutoff_at=args.cutoff_at,
        checkpoints=checkpoints,
        exclude_profiles=exclude_profiles,
        trigger_id=args.trigger_id,
        run_id=run_id,
    ), window_specs, config.profiles_root)
    all_events.extend(session_events)
    all_sources.append(SourceStatus(**session_status))

    # Assign events to windows
    window_event_ids = {w: [] for w in ready_windows}
    for event in all_events:
        occurred = int(datetime.fromisoformat(event.occurred_at.replace("Z", "+00:00")).timestamp())
        for window, spec in ready_windows.items():
            if spec.from_ts <= occurred < spec.to_ts:
                window_event_ids[window].append(event.id)

    # Update window specs with event_ids
    for window, event_ids in window_event_ids.items():
        window_specs[window].event_ids = event_ids

    # Determine overall status
    source_statuses = [s.status for s in all_sources]
    if "failed" in source_statuses:
        overall_status = "failed"
    elif "partial" in source_statuses:
        overall_status = "partial"
    else:
        overall_status = "ok"

    # Build output
    output = CollectorOutput(
        schema_version="1.0",
        run_id=run_id,
        coordinator_profile_id=args.coordinator_profile,
        started_at=datetime.fromtimestamp(args.cutoff_at, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
        cutoff_at=datetime.fromtimestamp(args.cutoff_at, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
        trigger_id=args.trigger_id,
        status=overall_status,
        windows={w: WindowInfo(**spec.to_dict()) for w, spec in window_specs.items()},
        events=all_events,
        sources=all_sources,
        errors=[],
    )

    # Handle large payload
    artifact_mgr = ArtifactManager(config)
    artifact_sha256 = hashlib.sha256(output.to_json(indent=2).encode('utf-8')).hexdigest()
    output, artifact_path = artifact_mgr.maybe_store_artifact(output)

    # Publish the binding before reporting success; an orphan is never adopted.
    store.update_run_status(run_id, "collected", result_path=artifact_path, result_sha256=artifact_sha256)

    # Write output
    json_str = output.to_json()
    if args.out_json == "-":
        print(json_str)
    else:
        Path(args.out_json).write_text(json_str, encoding="utf-8")

    # If artifact was created, print path to stderr for skill to pick up
    if artifact_path:
        print(f"ARTIFACT:{artifact_path}", file=sys.stderr)


    return 0 if overall_status != "failed" else 1


if __name__ == "__main__":
    sys.exit(main())
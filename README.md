# Attention Coordinator

[![Hermes Agent](https://img.shields.io/badge/Hermes_Agent-plugin-6246EA)](https://hermes-agent.nousresearch.com/docs/) ![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB) ![Stage](https://img.shields.io/badge/stage-sandbox-orange) ![Default](https://img.shields.io/badge/default-HOLD-475569)

[Русский](README.ru.md) · [Setup](#installation) · [Routing](NATIVE_RULES.md) · [Development](#development) · [Roadmap](PLAN.md)

A **Hermes Agent plugin** that helps decide when to interrupt you. It reads a previously collected batch of events, separates useful updates from noise and asks before taking a limited action. No Hermes Core patch is required.

> [!IMPORTANT]
> **Sandbox preview.** Installation does not connect Gmail, read sessions or start the schedule. The only executor writes a test note to local SQLite. Use synthetic data for trials.

The default `pinned` mode reviews one collected run. For automatic review, set `native.mode` to `automatic`, leave `run_id` empty and list the source profiles in `session_profiles` (never the coordinator itself). With the gate enabled, the first scheduled tick sets a baseline without reading history. Later ticks read `cron`, `bot_room` and `webhook` messages from those profiles in read-only mode. Their content goes to the configured model. An unfinished collection blocks new reads. Bot Chat receipts are not approvals.

## How it works

```mermaid
flowchart LR
    A[Collected JSON + SQLite] --> B[Hermes Routine]
    B --> C{Decision}
    C -->|Noise| D[No notification]
    C -->|Information| E[Telegram or Bot Chat]
    C -->|Question| F[Verified Telegram reply]
    F -->|Clarification| G[Store context only]
    F -->|Exact approval| H[Sandbox note]
```

| Example | Decision | Result |
|---|---|---|
| Routine heartbeat | Silence | No message |
| A build stopped | Information | One notice; no answer required |
| “May or June?” | Clarification | The reply adds context, never permission |
| “Create the note Release R7?” | Approval | Only the exact request-bound `APPROVE <digest>` can authorize that note |

The collector supports Gmail and Hermes session events. The native tool validates the stored artifact and its run before analysis. The coordinator saves the plan, tracks delivery and continues a pending plan on the next inspection. It advances checkpoints only after the work is reconciled. An uncertain send stops automatic retries; this is not an exactly-once guarantee.

## Installation

Use a recent Hermes CLI with plugin commands, Automation Blueprints, profile-scoped cron and Python 3.11+. Review [plugin.yaml](plugin.yaml) before accepting its Python dependencies. On a new named profile:

```bash
hermes profile create attention-coordinator --no-credentials --no-skills --no-alias
hermes -p attention-coordinator plugins install kas-cor/attention-coordinator/plugins/attention-coordinator --enable --yes-deps
hermes -p attention-coordinator ac-native setup
hermes -p attention-coordinator ac-native poll
hermes -p attention-coordinator cron list --all
```

Skip the first command if the dedicated profile already exists. `--no-credentials` avoids copying keys; it does not isolate Hermes from shared logins. **Expected:** `HOLD`, one paused `attention-coordinator-hourly` Routine (`0 * * * *`, local delivery). `setup` can be repeated while paused. It keeps the job ID and existing settings. Do not also create the template manually.

## Configuration

Hermes stores settings under `plugins.entries.attention-coordinator.settings.native` in the selected profile. `setup` creates them; no tokens belong in the repository.

| Key | Meaning |
|---|---|
| `profile`, `job_id` | Bound by setup to the named profile and its own Routine |
| `gate` | `hold` by default; `enabled` is a separate opt-in for a prepared test |
| `run_id` | Empty until a specific collected run is selected |
| `telegram_owner` | Optional numeric **string** for the owner's Telegram private chat |
| `mobile_push` | `false` by default. When enabled the connector receives the full notice; paired devices may display it |

`<profile-home>/attention-sandbox/` holds `state.db` and `artifacts/`. Delivery state and test notes are created there as needed, outside the checkout. The native path does not use Unified Notify. See [the run contract](NATIVE_RULES.md) before changing any gate. A manual run, delegated caller or unrelated job is not an authorized scheduled invocation.

[Telegram](TELEGRAM.md) handles replies. [Bot Chat](BOT_CHAT.md) handles information only; push cannot approve actions. If no verified channel exists, questions stop before dispatch. In-flight bindings may require manual reconciliation after a restart.

## Updates

```bash
hermes -p attention-coordinator plugins update attention-coordinator
hermes -p attention-coordinator ac-native poll
```

The installation tracks GitHub, not a directory symlink. Review changes before updating. Setup does not overwrite an existing Routine prompt. A missing command usually means the wrong profile, disabled plugin or unavailable dependencies; check `hermes -p attention-coordinator plugins list`.

## Development

Install the **subdirectory**, not the repository root: the root includes adversarial test data. Edit `src/` and `plugin.yaml`, run `python scripts/package_plugin.py` on a workstation and commit the generated plugin with its sources. Use `--check` to verify parity.

Run `python -m pytest -q tests/test_setup.py tests/test_native_runtime.py` in a disposable environment. The full suite also needs `TEST_UNIFIED_NOTIFY_CLI` pointing to an isolated legacy CLI copy. [Native smoke test](integration/hermes_agent/native_smoke.py) uses the real Hermes registry with synthetic transport and cron context. [Earlier model evaluation](integration/hermes_agent/STAGE5.md) used a different, isolated queue. Neither proves live delivery. Report reproducible bugs in [Issues](https://github.com/kas-cor/attention-coordinator/issues) without private messages, credentials or databases.

## Google sources (optional)

Automatic mode uses Hermes hosted connectors through `tools.connectors.read.read_connector`, the read-only backend of `hermes connectors call`. Authorize each service in Hermes and check `hermes -p PROFILE connectors accounts`. Under `plugins.entries.attention-coordinator.settings.native` add only the desired keys:

```yaml
google:
  gmail: user@example.org
  calendar: true
  drive: true
```

Defaults off. Gmail verifies the mailbox and reads inbox/sent metadata using connector timestamps. Calendar tracks edits in the primary calendar, not future occurrences. Drive lists modified non-trashed file metadata only. No downloads, sends, writes or separate OAuth. Use one active account per connector. Output is untrusted, for inference only. Sources share the existing review windows; incomplete Google reads hold checkpoints for a later retry. Do not enable with overlapping webhooks unless duplicate inputs are acceptable.

`google.since` (Unix seconds) limits new Google reads without changing profile checkpoints.

## 0.4.0

Set `native.paged_review: true` for tool-free informational analysis using the profile model. Large batches always take this path. Each page requires one verdict per key. Incomplete responses resume without checkpoint advancement. More than 20 distinct notices require triage. Durable Bot Chat notices can settle after commit; `unknown` still blocks. `ac-native progress` shows counts. `ac-native recover RUN SHA256` rechecks one committed artifact without sending or moving checkpoints.

"""Callable synthetic workflow, not a production reply or action integration.

The caller must supply an isolated state store, artifact manager and official
UnifiedNotifyAdapter pointed at a synthetic home, plus a *trusted fixture*
receipt adapter. A queue status or user-supplied reply is not a verified receipt.
The receipt adapter is a test trust boundary, not proof of a person's identity.
No production receipt verifier is implemented; do not wire this to live state.

This entry point delegates to the existing offline consumer, which uses the same
artifact validation and atomic finalization primitives as resume_collected.
Its only action is the transactional SQLite fixture record 'fixture_approved';
it does not accept or execute action commands. The injected notify and receipt
adapters themselves are trusted dependencies, not untrusted input.
"""

from src.offline_consumer import run_offline


def run_synthetic_workflow(store, artifact_manager, analysis, notify_adapter, receipt_adapter=None):
    """Enqueue once, validate a fixture receipt, and atomically commit the run.

    Invalid/absent receipts raise and leave the collected run uncommitted. An
    uncertain enqueue requires reconciliation; the workflow does not retry it.
    """
    return run_offline(store, artifact_manager, analysis, notify_adapter, receipt_adapter)

import pytest

from test_offline_consumer_flow import flow, FixtureReceipt
from test_resume_collected_cli import collected


def test_workflow_commits_once_through_official_queue(flow):
    from src.offline_workflow import run_synthetic_workflow

    store, manager, analysis, adapter, _ = flow
    result = run_synthetic_workflow(store, manager, analysis, adapter, FixtureReceipt())
    assert result['status'] == 'committed'
    assert adapter.status(result['notification_id'])['status'] == 'pending'
    assert store.get_checkpoint('hour') == 120
    assert store.is_event_processed('gmail:fixture@example.test:msg-1')
    with store._conn() as conn:
        assert conn.execute('select action from synthetic_actions').fetchall()[0][0] == 'fixture_approved'
        assert conn.execute('select count(*) from synthetic_actions').fetchone()[0] == 1
        assert conn.execute("select status from triggers where trigger_id='t'").fetchone()[0] == 'processed'
    with pytest.raises(ValueError):
        run_synthetic_workflow(store, manager, analysis, adapter, FixtureReceipt())


def test_foreign_receipt_and_missing_receipt_block_commit_and_retry_reuses_enqueue(flow):
    from src.offline_workflow import run_synthetic_workflow

    store, manager, analysis, adapter, _ = flow
    with pytest.raises(ValueError):
        run_synthetic_workflow(store, manager, analysis, adapter, FixtureReceipt(lambda receipt: receipt.update(notification_id='foreign')))
    with pytest.raises(ValueError):
        run_synthetic_workflow(store, manager, analysis, adapter, None)
    assert store.get_checkpoint('hour') == 60
    assert store.get_run('r')['status'] == 'collected'
    with store._conn() as conn:
        notification_id = conn.execute('select notification_id from notify_correlations').fetchone()[0]
        assert not conn.execute("select 1 from sqlite_master where name='synthetic_actions'").fetchone()
    result = run_synthetic_workflow(store, manager, analysis, adapter, FixtureReceipt())
    assert result['notification_id'] == notification_id
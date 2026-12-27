import multiprocessing
from types import SimpleNamespace

import pytest

from src.checkpoints import CheckpointStore

CHECKPOINTS = dict.fromkeys(('hour', 'day', 'week'), 60)


def worker(path, n, barrier, queue):
    store = CheckpointStore(SimpleNamespace(state_db=path))
    barrier.wait(timeout=10)
    try:
        store.create_run(f'r{n}', f't{n}', 120, {}, checkpoints=CHECKPOINTS)
        queue.put('claimed')
    except RuntimeError:
        queue.put('blocked')


def test_distinct_triggers_only_one_process_claims(tmp_path):
    path = tmp_path / 'state.db'
    store = CheckpointStore(SimpleNamespace(state_db=path))
    for key, value in CHECKPOINTS.items():
        store.set_checkpoint(key, value)
    ctx = multiprocessing.get_context('spawn')
    barrier, queue = ctx.Barrier(2), ctx.Queue()
    processes = [ctx.Process(target=worker, args=(path, n, barrier, queue)) for n in range(2)]
    for process in processes:
        process.start()
    results = [queue.get(timeout=20) for _ in processes]
    for process in processes:
        process.join(timeout=20)
        assert process.exitcode == 0
    assert sorted(results) == ['blocked', 'claimed']


@pytest.mark.parametrize('status', ['collecting', 'collected', 'analyzing', 'notifying', 'delegating'])
def test_active_run_blocks_other_trigger(tmp_path, status):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    for key, value in CHECKPOINTS.items():
        store.set_checkpoint(key, value)
    store.create_run('first', 'first', 120, {})
    store.update_run_status('first', status, **({'result_path': '/synthetic', 'result_sha256': 'a' * 64} if status == 'collected' else {}))
    with pytest.raises(RuntimeError):
        store.create_run('second', 'second', 120, {}, checkpoints=CHECKPOINTS)
    assert store.get_run('second') is None


@pytest.mark.parametrize('status', ['created', 'failed', 'completed', 'committed', 'processed', 'cancelled'])
def test_inactive_run_does_not_block_other_trigger(tmp_path, status):
    store = CheckpointStore(SimpleNamespace(state_db=tmp_path / 'state.db'))
    for key, value in CHECKPOINTS.items():
        store.set_checkpoint(key, value)
    store.create_run('first', 'first', 120, {})
    store.update_run_status('first', status)
    assert store.create_run('second', 'second', 120, {}, checkpoints=CHECKPOINTS) == 'second'

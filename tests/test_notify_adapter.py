import json
import os
import sys
from pathlib import Path

import pytest

from src.notify_adapter import UnifiedNotifyAdapter


def test_real_cli_enqueue_status_isolated(tmp_path):
    cli = os.environ.get('TEST_UNIFIED_NOTIFY_CLI')
    if not cli:
        pytest.skip('set TEST_UNIFIED_NOTIFY_CLI to an isolated official CLI copy')
    home = tmp_path / 'hermes'
    home.mkdir()
    adapter = UnifiedNotifyAdapter([sys.executable, cli], home)
    item = {'category': 'needs_owner', 'source': 'attention-coordinator', 'source_id': 'run:r', 'title': 'Decision', 'body': 'Approve?'}
    result = adapter.enqueue(item)
    assert result['inserted'] is True
    assert adapter.status(result['id'])['status'] == 'pending'
    assert adapter.enqueue(item)['id'] == result['id']
    assert adapter.enqueue(item)['inserted'] is False
    assert (home / 'data' / 'unified-notify.sqlite3').is_file()


def test_adapter_fails_closed_on_invalid_cli_response(tmp_path):
    fake = tmp_path / 'bad.py'
    fake.write_text('print("{}")')
    adapter = UnifiedNotifyAdapter([sys.executable, str(fake)], tmp_path)
    with pytest.raises(ValueError):
        adapter.enqueue({'source': 'x'})

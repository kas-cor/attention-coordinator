import sys
from types import SimpleNamespace as NS
import pytest
from test_automatic import sandbox, source, tick, CFG, NEXT
from src.event_notifications import event_identity
from src.recovery import load_collected_artifact
from src.checkpoints import CheckpointStore


@pytest.fixture
def portal(monkeypatch):
    calls = []
    pages = {
        'GMAIL_GET_PROFILE': {'emailAddress': 'lab@example.org'},
        'GMAIL_FETCH_EMAILS': {'messages': [{'messageId': 'm'}]},
        'GMAIL_FETCH_MESSAGE_BY_MESSAGE_ID': {'messageId': 'm', 'messageTimestamp': '1970-01-01T01:02:00Z', 'subject': 'Hello', 'messageText': 'private'},
        'GOOGLEDRIVE_FIND_FILE': {'files': [{'id': 'f', 'modifiedTime': '1970-01-01T01:04:00Z', 'name': 'Document'}]},
        'GOOGLECALENDAR_EVENTS_LIST': {'items': [{'id': 'e', 'updated': '1970-01-01T01:03:00Z', 'summary': 'Meeting', 'start': {'date': '1970-01-02'}}]},
    }
    def read(app, tool, args, **kw):
        calls.append((tool, args))
        return dict(connector=app, tool=tool, data=dict(successful=True, data=pages[tool]), data_use=['no_training'])
    monkeypatch.setitem(sys.modules, 'tools.connectors.read', NS(read_connector=read))
    return pages, calls


ALL = dict(CFG, google={'gmail': 'lab@example.org', 'calendar': True, 'drive': True})


def test_native_google(sandbox, portal):
    root, _ = sandbox
    source(root)
    assert tick(root, cfg=ALL) is None and not portal[1]
    rid = tick(root, NEXT, ALL)
    assert rid and portal[1]
    store = CheckpointStore(NS(state_db=root/'state.db'))
    from src.artifacts import ArtifactManager
    output = load_collected_artifact(store, rid, artifact_manager=ArtifactManager(NS(artifacts_dir=root/'artifacts', max_json_size=0), read_only=True))
    assert {s.source for s in output.sources} == {'hermes_sessions','gmail','googlecalendar','googledrive'}
    assert 'private' not in output.to_json()
    for e in output.events:
        event_identity(e)
        assert e.id in output.windows['hour'].event_ids
    count = len(portal[1])
    assert tick(root, NEXT, ALL) == rid and len(portal[1]) == count
    assert tick(root, NEXT, CFG) is None


@pytest.mark.parametrize('broken', ['mailbox','truncated','missing','cycle','wrong_id'])
def test_no_checkpoint_on_error(sandbox, portal, broken):
    root, _ = sandbox
    source(root)
    pages, calls = portal
    if broken == 'mailbox': pages['GMAIL_GET_PROFILE']['emailAddress'] = 'other@example.org'
    if broken == 'truncated': pages['GOOGLEDRIVE_FIND_FILE']['incompleteSearch'] = True
    if broken == 'missing': pages['GOOGLECALENDAR_EVENTS_LIST'] = {}
    if broken == 'cycle': pages['GOOGLECALENDAR_EVENTS_LIST']['nextPageToken'] = 'again'
    if broken == 'wrong_id': pages['GMAIL_FETCH_MESSAGE_BY_MESSAGE_ID']['messageId'] = 'wrong'
    tick(root, cfg=ALL)
    assert tick(root, NEXT, ALL) is None
    assert CheckpointStore(NS(state_db=root/'state.db')).get_checkpoint('hour') == 3660
    if broken == 'mailbox': assert len(calls) == 1

def test_google_activation_floor(sandbox, portal):
    root, _ = sandbox
    source(root)
    tick(root)
    cfg = dict(ALL, google=dict(ALL['google'], since=3800))
    rid = tick(root, NEXT, cfg)
    assert rid
    args = dict(portal[1])
    assert 'after:3799 ' in args['GMAIL_FETCH_EMAILS']['query']
    assert '01:03:20Z' in args['GOOGLEDRIVE_FIND_FILE']['q']
    assert '01:03:20Z' in args['GOOGLECALENDAR_EVENTS_LIST']['updatedMin']
    from src.artifacts import ArtifactManager
    output = load_collected_artifact(CheckpointStore(NS(state_db=root/'state.db')), rid,
        artifact_manager=ArtifactManager(NS(artifacts_dir=root/'artifacts', max_json_size=0), read_only=True))
    assert {e.source for e in output.events} == {'hermes_sessions', 'googledrive'}

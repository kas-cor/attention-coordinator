"""Hermes hosted connector reads. No direct Google credentials or write tools."""
from datetime import datetime, UTC
from time import monotonic

TOOLS = {
    'GMAIL_GET_PROFILE': 'gmail',
    'GMAIL_FETCH_EMAILS': 'gmail',
    'GMAIL_FETCH_MESSAGE_BY_MESSAGE_ID': 'gmail',
    'GOOGLECALENDAR_EVENTS_LIST': 'googlecalendar',
    'GOOGLEDRIVE_FIND_FILE': 'googledrive',
}


def read(tool, args, deadline):
    from tools.connectors.read import read_connector
    app = TOOLS[tool]
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError('Google read budget exhausted')
    result = read_connector(app, tool, args, timeout=min(remaining, 25))
    wrap = result['data']
    if (result['connector'] != app or result['tool'] != tool
            or result.get('error') or result.get('files') or wrap.get('successful') is not True
            or wrap.get('error') or not isinstance(wrap.get('data'), dict)
            or set(result.get('data_use', [])) - {'no_training'}):
        raise ValueError('invalid connector result')
    data = wrap['data']
    if (data.get('error') or data.get('incompleteSearch') or data.get('pagetoken_dropped') or data.get('truncated')
            or 'ERROR' in str(data.get('composio_execution_message', '')).upper()):
        raise ValueError('incomplete connector result')
    return data


def pages(tool, args, field, limit, deadline):
    seen = set()
    for _ in range(limit):
        data = read(tool, args, deadline)
        if not isinstance(data.get(field), list):
            raise ValueError('missing result list')
        yield from data[field]
        token = data.get('nextPageToken')
        if token in (None, ''):
            return
        if not isinstance(token, str) or not token.strip() or token in seen:
            raise ValueError('invalid pagination')
        seen.add(token)
        args = {**args, 'page_token' if field == 'messages' else 'pageToken': token}
    raise ValueError('page limit reached')


def timestamp(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError('missing timezone')
    return dt.astimezone(UTC)
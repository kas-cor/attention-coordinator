"""Optional read-only Google inputs. Windows track changes, not meeting times."""
from datetime import UTC, datetime
from time import monotonic
from types import SimpleNamespace

from src.gmail_adapter import GmailAdapter
from src.google_read import pages, timestamp
from src.schema import Event, EventRef


def enabled(settings):
    if not isinstance(settings, dict) or settings.keys() - {'gmail', 'calendar', 'drive', 'since'}:
        raise ValueError('invalid Google settings')
    if type(settings.get('since', 0)) is not int or settings.get('since', 0) < 0:
        raise ValueError('expected activation time in epoch seconds')
    sources = set()
    mailbox = settings.get('gmail', '')
    if not isinstance(mailbox, str) or mailbox and (mailbox.count('@') != 1 or not all(mailbox.split('@'))):
        raise ValueError('expected mailbox address')
    if mailbox:
        sources.add('gmail')
    for key in ('calendar', 'drive'):
        if type(settings.get(key, False)) is not bool:
            raise ValueError('expected boolean')
        if settings.get(key):
            sources.add('google' + key)
    return sources


def collect_google(profile, settings, specs, start, cutoff):
    sources = enabled(settings)
    start = max(start, settings.get('since', 0))
    if start >= cutoff:
        return
    if 'gmail' in sources:
        adapter = GmailAdapter(SimpleNamespace(gmail_enabled=True, gmail_metadata_only=True,
            gmail_mailbox=settings['gmail'], collection_timeout=75, gmail_page_limit=10))
        events, status = adapter.collect(None, {'google': SimpleNamespace(from_ts=start, to_ts=cutoff,
            status=SimpleNamespace(value='ready'))})
        if not status['complete']:
            raise ValueError('incomplete Gmail batch')
        yield 'gmail', events
    lower, upper = [datetime.fromtimestamp(x, UTC).isoformat().replace('+00:00','Z')
                    for x in (start, cutoff)]
    deadline = monotonic() + 60
    for app in sorted(sources - {'gmail'}):
        calendar = app == 'googlecalendar'
        if calendar:
            rows = pages('GOOGLECALENDAR_EVENTS_LIST', dict(calendarId='primary', updatedMin=lower,
                showDeleted=True, maxResults=250,
                fields='nextPageToken,items(id,updated,summary,start,end,status)'), 'items', 10, deadline)
        else:
            rows = pages('GOOGLEDRIVE_FIND_FILE', dict(corpora='user', pageSize=100,
                q=f"trashed = false and modifiedTime >= '{lower}' and modifiedTime < '{upper}'",
                fields='nextPageToken,incompleteSearch,files(id,name,modifiedTime)'), 'files', 10, deadline)
        events, seen = [], set()
        for row in rows:
            instant = timestamp(row['updated' if calendar else 'modifiedTime'])
            if not start <= instant.timestamp() < cutoff:
                continue
            if not isinstance(row['id'], str) or not row['id'].strip() or row['id'] in seen:
                raise ValueError('invalid or duplicate Google item')
            seen.add(row['id'])
            revision = row['id'] + '@' + instant.isoformat()
            title = (row.get('summary') or 'Calendar change') if calendar else row['name']
            content = 'File modified'
            if calendar:
                when = row.get('start') or {}
                content = str(row.get('status', '')) + ' ' + str(when.get('dateTime') or when.get('date', ''))
            events.append(Event(id=f'{app}:{profile}:{revision}', source=app, profile_id=profile,
                occurred_at=instant.isoformat(), actor=app, title=title[:500], content=content[:500],
                references=EventRef(message_id=revision, event_id=row['id'])))
        yield app, events
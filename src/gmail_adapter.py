"""Gmail adapter using Hermes hosted connectors."""
from time import monotonic
from src.google_read import read, pages, timestamp
from datetime import datetime, timezone
from typing import Any

from src.config import CollectorConfig, RunConfig
from src.schema import Event, EventMetadata, EventRef


class GmailAdapter:
    """Collects Gmail messages via Hermes."""

    def __init__(self, config: CollectorConfig):
        self.config = config

    def collect(
        self, run: RunConfig, window_specs: dict[str, Any]
    ) -> tuple[list[Event], dict[str, Any]]:
        """
        Collect Gmail messages for all READY windows.

        Returns:
            (events, source_status)
        """
        if not self.config.gmail_enabled:
            return [], {"source": "gmail", "status": "ok", "complete": True, "event_count": 0}

        # Find earliest 'from' across ready windows
        ready_windows = {
            w: spec for w, spec in window_specs.items()
            if spec.status.value == "ready"
        }
        if not ready_windows:
            return [], {"source": "gmail", "status": "ok", "complete": True, "event_count": 0}

        earliest_from = min(spec.from_ts for spec in ready_windows.values())
        latest_to = max(spec.to_ts for spec in ready_windows.values())

        # Validate mailbox identity early - fail-closed before processing any messages
        mailbox = self.config.gmail_mailbox
        if not mailbox or mailbox == "me":
            return [], {
                "source": "gmail",
                "status": "failed",
                "complete": False,
                "event_count": 0,
                "error": "mailbox identity not configured: gmail_mailbox must be explicitly set to a verified email address, not 'me' or empty",
            }

        query = f"after:{earliest_from - 1} before:{latest_to} {{in:inbox in:sent}}"
        try:
            messages, incomplete = self._fetch_messages(query)
        except Exception:
            return [], dict(source='gmail', status='failed', complete=False,
                            event_count=0, error='Gmail connector read failed')

        events = []
        for msg in messages:
            if not isinstance(msg, dict):
                incomplete = True
                continue
            if "internalDate" not in msg:
                incomplete = True
            try:
                event = self._message_to_event(msg, earliest_from, latest_to)
            except (ValueError, TypeError, KeyError, AttributeError, OverflowError, OSError):
                incomplete = True
                continue
            if event:
                events.append(event)

        source_status = {
            "source": "gmail",
            "status": "partial" if incomplete else "ok",
            "complete": not incomplete,
            "event_count": len(events),
        }

        return events, source_status

    def _fetch_messages(self, query: str) -> tuple[list[dict], bool]:
        deadline = monotonic() + self.config.collection_timeout
        mailbox = self.config.gmail_mailbox
        if read('GMAIL_GET_PROFILE', {}, deadline)['emailAddress'].casefold() != mailbox.casefold():
            raise ValueError('mailbox mismatch')
        args = dict(query=query, ids_only=True, max_results=500, include_spam_trash=False)
        messages, seen = [], set()
        try:
            for row in pages('GMAIL_FETCH_EMAILS', args, 'messages', self.config.gmail_page_limit, deadline):
                mid = row.get('messageId') or row.get('id')
                if not isinstance(mid, str) or not mid.strip() or mid in seen:
                    raise ValueError('invalid message identity')
                seen.add(mid)
                data = read('GMAIL_FETCH_MESSAGE_BY_MESSAGE_ID', dict(
                    message_id=mid, format='metadata' if self.config.gmail_metadata_only else 'full'), deadline)
                if (data.get('messageId') or data.get('id')) != mid:
                    raise ValueError('mismatched Gmail detail')
                msg = dict(data, id=mid, payload=data.get('payload') or {})
                if 'internalDate' not in data and data.get('messageTimestamp'):
                    msg['internalDate'] = str(int(timestamp(data['messageTimestamp']).timestamp() * 1000))
                messages.append(msg)
        except Exception:
            return messages, True
        return messages, False

    def _message_to_event(
        self, msg: dict, window_from: int, window_to: int
    ) -> Event | None:
        """Convert Gmail message to Event."""
        msg_id = msg.get("id")
        if not msg_id:
            return None

        # Mailbox identity already validated in collect()
        mailbox = self.config.gmail_mailbox

        # Extract headers
        headers = {h["name"].lower(): h["value"] for h in msg.get("payload", {}).get("headers", [])}
        subject = msg.get("subject") or headers.get("subject", "(no subject)")
        from_addr = msg.get("sender") or headers.get("from", "unknown")
        date_str = headers.get("date")
        thread_id = msg.get("threadId")

        # Prefer internalDate; hosted responses may only expose messageTimestamp.
        if "internalDate" in msg:
            internal_date = msg["internalDate"]
            if not isinstance(internal_date, str) or not internal_date.isascii() or not internal_date.isdigit():
                raise ValueError("invalid Gmail internalDate")
            occurred_ts = int(internal_date) // 1000
            datetime.fromtimestamp(occurred_ts, tz=timezone.utc)
        else:
            # Compatibility with older responses that omit internalDate.
            from email.utils import parsedate_to_datetime
            occurred_dt = parsedate_to_datetime(date_str) if date_str else None
            if occurred_dt is None or occurred_dt.utcoffset() is None:
                raise ValueError("missing or invalid Gmail date")
            occurred_ts = int(occurred_dt.timestamp())

        # Skip if outside our overall window
        if not (window_from <= occurred_ts < window_to):
            return None

        # Metadata-only smoke runs deliberately never inspect or extract bodies.
        body = "" if self.config.gmail_metadata_only else (msg.get("messageText") or self._extract_body(msg.get("payload", {})))

        # Attachments
        attachments = []
        for part in msg.get("payload", {}).get("parts", []):
            if part.get("filename"):
                attachments.append(part["filename"])

        # Labels
        labels = msg.get("labelIds", [])
        unread = "UNREAD" in labels

        # Source-qualified event ID: gmail:{mailbox}:msg-{message_id}
        event_id = f"gmail:{mailbox}:msg-{msg_id}"

        return Event(
            id=event_id,
            source="gmail",
            version=1,
            mailbox=mailbox,
            occurred_at=datetime.fromtimestamp(occurred_ts, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
            thread_id=thread_id,
            actor=from_addr,
            title=subject,
            content=body[:5000],  # Truncate for size
            references=EventRef(message_id=msg_id, thread_id=thread_id),
            metadata=EventMetadata(unread=unread, attachments=attachments),
        )

    def _extract_body(self, payload: dict) -> str:
        """Extract plain text body from Gmail payload."""
        if "body" in payload and payload["body"].get("data"):
            import base64
            return base64.urlsafe_b64decode(payload["body"]["data"]).decode("utf-8", errors="ignore")

        for part in payload.get("parts", []):
            if part.get("mimeType") == "text/plain" and part.get("body", {}).get("data"):
                import base64
                return base64.urlsafe_b64decode(part["body"]["data"]).decode("utf-8", errors="ignore")
            if part.get("parts"):
                result = self._extract_body(part)
                if result:
                    return result
        return ""
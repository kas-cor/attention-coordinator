"""Gmail adapter using Google Workspace CLI (gws)."""
import json
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from src.config import CollectorConfig, RunConfig
from src.schema import Event, EventMetadata, EventRef


class GmailAdapter:
    """Collects Gmail messages via gws CLI."""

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

        # Build gws query: after:timestamp before:timestamp
        # Gmail interprets date-only searches in Pacific time; overfetch one day
        # so a UTC window beginning before Pacific midnight is never missed.
        after_day = datetime.fromtimestamp(earliest_from, tz=timezone.utc) - timedelta(days=1)
        after_str = after_day.strftime("%Y/%m/%d")
        before_day = datetime.fromtimestamp(latest_to, tz=timezone.utc) + timedelta(days=1)
        before_str = before_day.strftime("%Y/%m/%d")
        query = f"after:{after_str} before:{before_str}"

        try:
            messages, incomplete = self._fetch_messages(query)
        except Exception as e:
            return [], {
                "source": "gmail",
                "status": "failed",
                "complete": False,
                "event_count": 0,
                "error": str(e),
            }

        # Validate mailbox identity early - fail-closed before processing any messages
        mailbox = self.config.gws_user_id
        if not mailbox or mailbox == "me":
            return [], {
                "source": "gmail",
                "status": "failed",
                "complete": False,
                "event_count": 0,
                "error": "mailbox identity not configured: gws_user_id must be explicitly set to a verified email address, not 'me' or empty",
            }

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

        # Assign events to windows
        window_event_ids = {w: [] for w in ready_windows}
        for event in events:
            occurred = int(datetime.fromisoformat(event.occurred_at.replace("Z", "+00:00")).timestamp())
            for window, spec in ready_windows.items():
                if spec.from_ts <= occurred < spec.to_ts:
                    window_event_ids[window].append(event.id)

        source_status = {
            "source": "gmail",
            "status": "partial" if incomplete else "ok",
            "complete": not incomplete,
            "event_count": len(events),
        }

        return events, source_status

    def _fetch_messages(self, query: str) -> tuple[list[dict], bool]:
        """Fetch bounded Gmail metadata/details using the gws JSON params API."""
        metadata_only = self.config.gmail_metadata_only
        params = {
            "userId": self.config.gws_user_id,
            "q": query,
            "maxResults": 500,
        }
        cmd = [self.config.gws_path, "gmail", "users", "messages", "list"]
        cmd.extend(["--page-all", "--page-limit", str(self.config.gmail_page_limit)])
        cmd.extend(["--params", json.dumps(params)])

        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=self.config.collection_timeout,
        )

        if result.returncode != 0:
            raise RuntimeError(f"gws failed: {result.stderr}")

        raw_output = result.stdout.strip()
        pages = []
        if raw_output:
            try:
                decoded = json.loads(raw_output)
                pages = decoded if isinstance(decoded, list) else [decoded]
            except json.JSONDecodeError:
                # Some gws builds emit NDJSON; parse one object per non-empty line.
                for line in raw_output.splitlines():
                    if line.strip():
                        pages.append(json.loads(line))

        if not pages:
            raise ValueError("empty Gmail list response")
        for page in pages:
            if not isinstance(page, dict) or "error" in page:
                raise ValueError("invalid Gmail list response")
            if "messages" in page:
                if not isinstance(page["messages"], list):
                    raise ValueError("invalid Gmail messages list")
            elif not (isinstance(page.get("resultSizeEstimate"), int) and page["resultSizeEstimate"] == 0):
                raise ValueError("unrecognized Gmail list response")
        incomplete = bool(pages[-1].get("nextPageToken"))
        messages = []
        for page in pages:
            if isinstance(page, dict) and isinstance(page.get("messages"), list):
                messages.extend(page["messages"])
            elif isinstance(page, dict) and page.get("id"):
                # Tolerate gws builds that emit one message per NDJSON line.
                messages.append(page)

        detailed = []
        for msg in messages:
            if not isinstance(msg, dict):
                incomplete = True
                continue
            msg_id = msg.get("id")
            if not msg_id:
                incomplete = True
                continue
            try:
                detail = self._get_message_detail(msg_id)
            except Exception:
                incomplete = True
                continue
            if isinstance(detail, dict) and detail.get("id") == msg_id:
                detailed.append(detail)
            else:
                incomplete = True
        return detailed, incomplete

    def _get_message_detail(self, msg_id: str) -> dict | None:
        metadata_only = self.config.gmail_metadata_only
        params = {
            "userId": self.config.gws_user_id,
            "id": msg_id,
            "format": "metadata" if metadata_only else "full",
        }
        if metadata_only:
            params["metadataHeaders"] = ["From", "To", "Subject", "Date"]

        cmd = [
            self.config.gws_path,
            "gmail", "users", "messages", "get",
            "--params", json.dumps(params),
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        if result.returncode == 0:
            return json.loads(result.stdout.strip())
        return None

    def _message_to_event(
        self, msg: dict, window_from: int, window_to: int
    ) -> Event | None:
        """Convert gws message to Event."""
        msg_id = msg.get("id")
        if not msg_id:
            return None

        # Mailbox identity already validated in collect()
        mailbox = self.config.gws_user_id

        # Extract headers
        headers = {h["name"].lower(): h["value"] for h in msg.get("payload", {}).get("headers", [])}
        subject = headers.get("subject", "(no subject)")
        from_addr = headers.get("from", "unknown")
        to_addr = headers.get("to", "")
        date_str = headers.get("date")
        thread_id = msg.get("threadId")

        # Gmail search uses internalDate, not the sender-controlled Date header.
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
        body = "" if self.config.gmail_metadata_only else self._extract_body(msg.get("payload", {}))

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
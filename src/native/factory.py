"""Channel factory: picks the delivery route, manages fallback and blocking.

Selection (decided once, before the first send attempt):
- Telegram is selected when it is configured as the recipient
  (use_telegram=True) AND a Telegram channel is present AND it reports
  connected.
- Otherwise Bot Chat is selected (stock mobile push when no phone is
  reachable).
- If only one channel is present, it is selected.

Fallback:
- At most one fallback, and only on 'unavailable' (before any transport
  attempt has been made on that channel). The routing adapter performs the
  fallback via factory.alternate.
- After an 'unknown' outcome the route is hard-blocked: no fallback, no
  retry, no further sends. This prevents self-unwinding of the routine.
"""
from __future__ import annotations
from typing import Any, Optional

from src.native.channels import Channel, OnReplyCallback


def _is_connected(channel: Optional[Channel]) -> bool:
    """Duck-typed connectivity check (real channels may omit this method)."""
    check = getattr(channel, 'is_connected', None)
    return bool(check()) if callable(check) else True


class ChannelFactory:
    """Holds both channels and the selection state.

    Call `select()` to resolve the primary route (idempotent).
    """

    def __init__(self,
                 telegram: Optional[Channel] = None,
                 bot_chat: Optional[Channel] = None,
                 use_telegram: bool = False) -> None:
        if telegram is None and bot_chat is None:
            raise ValueError('at least one channel is required')
        self._telegram = telegram
        self._bot_chat = bot_chat
        self._use_telegram = use_telegram
        self._primary: Optional[Channel] = None
        self._selected = False
        self._blocked = False

    # ------------------------------------------------------------------
    # Route selection
    # ------------------------------------------------------------------

    def select(self) -> Channel:
        """Resolve and lock the primary delivery route.

        Telegram when use_telegram and it is present and connected;
        otherwise Bot Chat; otherwise Telegram (it may report unavailable).
        """
        if self._selected:
            return self._primary  # type: ignore[return-value]
        if self._blocked:
            raise RuntimeError('route is hard-blocked')
        if (self._use_telegram
                and self._telegram is not None
                and _is_connected(self._telegram)):
            self._primary = self._telegram
        elif self._bot_chat is not None:
            self._primary = self._bot_chat
        else:
            self._primary = self._telegram
        self._selected = True
        return self._primary

    @property
    def route(self) -> Channel:
        """The primary channel (triggers select() on first access)."""
        if not self._selected:
            self.select()
        assert self._primary is not None
        return self._primary

    @property
    def alternate(self) -> Optional[Channel]:
        """The other channel, available for the single pre-attempt fallback."""
        primary = self.route
        if primary is self._telegram:
            return self._bot_chat
        if primary is self._bot_chat:
            return self._telegram
        return None

    @property
    def selected(self) -> str:
        """Stable identifier of the selected channel for storage/logs."""
        if self._blocked and self._primary is None:
            return 'blocked'
        route = self.route
        name = getattr(route, 'name', None)
        if not isinstance(name, str) or not name:
            name = type(route).__name__
        return name

    # ------------------------------------------------------------------
    # Blocking
    # ------------------------------------------------------------------

    @property
    def blocked(self) -> bool:
        return self._blocked

    def hard_block(self) -> None:
        """Permanently block the route after an 'unknown' outcome.

        Idempotent. Once blocked, the adapter must not attempt any further
        send or fallback on this route.
        """
        self._blocked = True

    # ------------------------------------------------------------------
    # Registration
    # ------------------------------------------------------------------

    def register_with_context(self, ctx: Any,
                              on_reply: Optional[OnReplyCallback] = None) -> None:
        """Register every provided channel with the plugin context so each
        can install its reply/trust hooks. `on_reply` is passed through to
        each channel's register()."""
        for channel in (self._telegram, self._bot_chat):
            if channel is None:
                continue
            register = getattr(channel, 'register', None)
            if callable(register):
                if on_reply is not None:
                    register(ctx, on_reply=on_reply)
                else:
                    register(ctx)

    def for_request(self) -> Channel:
        # The gateway may have connected after plugin registration or an earlier notice.
        if self._blocked:
            raise RuntimeError('route is hard-blocked')
        self._selected = False
        return self.select()

    def reset(self) -> None:
        """Reset selection/blocking state (test helper only)."""
        self._primary = None
        self._selected = False
        self._blocked = False


def make_factory(telegram: Optional[Channel] = None,
                 bot_chat: Optional[Channel] = None,
                 use_telegram: bool = False) -> ChannelFactory:
    """Construct a ChannelFactory with the given channels.

    use_telegram=True means a Telegram recipient is configured; the
    selection still honours connectivity (a disconnected Telegram falls
    back to Bot Chat before any attempt).
    """
    return ChannelFactory(telegram=telegram, bot_chat=bot_chat, use_telegram=use_telegram)

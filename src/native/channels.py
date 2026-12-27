"""Channel contract: the integration surface for native notification channels.

Implementations: src/native_telegram.py (TelegramChannel),
src/native_bot_chat.py (BotChatChannel).

Required methods (the only hard contract — duck-typed, no subclass needed):

- async send(text: str, request_id: str) -> dict
    Returns {'status': 'delivered'|'unknown'|'unavailable'|'queued',
             'message_id': str, 'chat_id': str}.
    'unavailable' is valid ONLY before the transport attempt has been made
    (no credentials, no reachable API). Once the attempt is in flight the
    outcome is 'delivered' or 'unknown' — never 'unavailable'.

- register(ctx, on_reply: OnReplyCallback = None) -> None
    Instance method on the channel. `ctx` is the plugin context.
    `on_reply` is a SYNCHRONOUS callback invoked by the channel when an
    incoming reply from a trusted identity is verified:
        on_reply(request_id, actor_id, chat_id, parent_id, message_id, text) -> bool
    The channel calls it by keyword; it must return True if the reply was
    consumed. The channel is the trust boundary: it only invokes on_reply
    for its verified trusted identity (e.g. the bound owner user_id,
    non-bot, matching chat/profile, reply-to our sent message).

Optional capability methods (duck-typed; defaults assume available):

- is_connected() -> bool   True if ready to send right now
- is_authorized() -> bool  True if a trusted authorization is present
  (Bot Chat returns False when no trusted authorization exists; in that
  state it grants no permissions and reports 'unavailable' from send()).

Authorization rules (enforced by the routing adapter, see NATIVE_RULES.md):
- A reply authorizes nothing by itself.
- Only 'APPROVE <digest>' on the one-shot correlated request authorizes.
- DENY, CLARIFY, repeats, and expired requests are NOT authorization.
- The actor identity is the trusted user_id verified by the channel; it is
  never taken from the reply text or from the model.
"""
from __future__ import annotations
import abc
from typing import Any, Callable, Optional

# Callback type: on_reply(request_id, actor_id, chat_id, parent_id, message_id, text) -> bool
# Channels may invoke it with positional or keyword arguments.
OnReplyCallback = Callable[[str, str, str, str, str, str], bool]


class Channel(metaclass=abc.ABCMeta):
    """Marker base for native notification channels.

    Real channel classes may or may not inherit from this (the factory
    duck-types the contract); inheritance only gives you the optional
    defaults below.
    """

    @abc.abstractmethod
    async def send(self, text: str, request_id: str) -> dict[str, Any]:
        """Send a notification.

        Returns {'status': str, 'message_id': str, 'chat_id': str} with
        status one of 'delivered' | 'unknown' | 'unavailable' | 'queued'.
        'unavailable' only before the attempt; 'unknown' once uncertain.
        """
        ...

    # Optional capabilities — safe defaults; real channels override or omit.

    def is_connected(self) -> bool:
        return True

    def is_authorized(self) -> bool:
        return True

    @property
    def name(self) -> str:
        return type(self).__name__

    def register(self, ctx: Any, on_reply: Optional[OnReplyCallback] = None) -> None:
        """Store the reply callback; real channels extend this to install
        their trust-verification hooks (pre/post gateway dispatch, etc.)."""
        self._on_reply = on_reply

    def __repr__(self) -> str:
        return (f"<{type(self).__name__} connected={self.is_connected()}"
                f" authorized={self.is_authorized()}>")

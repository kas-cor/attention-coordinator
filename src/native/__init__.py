"""Native notification channels: Telegram and Bot Chat routing without Unified Notify.

Automatic selection at connect time: Telegram when it is connected and a
recipient is configured, otherwise Bot Chat with the stock mobile push.
Fallback only before an attempt ('unavailable'); an 'unknown' outcome blocks
the route.  All gates are HOLD by default.  Authorization only via trusted
identity + one-time request correlation; expiry, denial, repeats and
clarifications never authorize.
"""
from src.native.channels import Channel, OnReplyCallback
from src.native.factory import ChannelFactory, make_factory
from src.native.routing import NativeNotifyAdapter, NativeReplyVerifier, GATE_HOLD, GATE_ENABLED
from src.native.cli import register_cli

__all__ = [
    "Channel", "OnReplyCallback",
    "ChannelFactory", "make_factory",
    "NativeNotifyAdapter", "NativeReplyVerifier",
    "GATE_HOLD", "GATE_ENABLED",
    "register_cli", "build_adapter", "register",
]


def build_adapter(factory, db_path, *, profile='isolated', queue='native', gate=GATE_HOLD):
    """Converged constructor: channels + profile DB -> adapter (+ verifier).

    Use this from the profile wiring once the TelegramChannel/BotChatChannel
    constructors are in place:

        factory = make_factory(telegram=tel, bot_chat=bot, use_telegram=bool(owner_id))
        adapter, verifier = build_adapter(factory, profile_db, profile='...')
        native.register(ctx, factory=factory, adapter=adapter)
    """
    adapter = NativeNotifyAdapter(factory, db_path, profile=profile, queue=queue, gate=gate)
    return adapter, NativeReplyVerifier(adapter)


def register(ctx, *, factory=None, adapter=None, db_path=None, profile='isolated',
             queue='native', gate=GATE_HOLD):
    """Stock plugin registration: one profile, HOLD by default.

    Without arguments: no model tools, CLI 'poll' reports HOLD, and the
    automation blueprint keeps deliver_default='local' (stock mobile push).
    With a factory/db_path (converged wiring) the adapter is built here,
    every channel is registered with ctx and wired to adapter.on_reply, and
    'poll' reports the real gate.
    """
    if adapter is None and factory is not None and db_path is not None:
        adapter = NativeNotifyAdapter(factory, db_path, profile=profile, queue=queue, gate=gate)
    if adapter is not None:
        if factory is None:
            factory = adapter._factory
        factory.register_with_context(ctx, on_reply=adapter.on_reply)
        try:
            ctx.native_adapter = adapter
        except Exception:
            pass
    register_cli(ctx, adapter=adapter)
    return adapter

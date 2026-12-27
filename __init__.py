"""Attention Coordinator plugin package (stock registration, HOLD by default).

Native channel routing without Unified Notify: automatic Telegram when the
configured owner destination is connected, otherwise Bot Chat with the stock
mobile push. Fallback is decided before the first send; afterwards the
selected route is blocked on unknown delivery.

By default HOLD. Only an explicitly pinned sandbox Routine gets the guarded tool.
"""
import sys
from pathlib import Path

_PLUGIN_DIR = Path(__file__).resolve().parent


def _load_native_module():
    """Import src.native from the plugin directory on the path."""
    _plugin_dir = str(_PLUGIN_DIR)
    if _plugin_dir not in sys.path:
        sys.path.insert(0, _plugin_dir)
    import src.native as native
    return native


def register(ctx):
    """Stock plugin registration: one profile, gated, no model tools."""
    native = _load_native_module()
    from src.native.runtime import register_profile
    return register_profile(ctx)

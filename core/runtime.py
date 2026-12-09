"""The host context this plugin copy is bound to, and everything derived from it.

`CTX` is set once by `register(ctx)`. Commands, tools and the scheduler read
settings and delivery adapters through here, so each is built one way.
"""
from __future__ import annotations

import logging
from typing import Any, Dict, Optional

from . import host, items
from .config import Settings

logger = logging.getLogger(__name__)

CTX: Any = None


def settings() -> Settings:
    return Settings.load(CTX)


def injector() -> Optional[host.Injector]:
    """A verified home-chat injector, or None outside a host process."""
    if CTX is None:
        return None
    return host.make_injector(CTX, items.get_home() or "")


def push_sender(current: Settings) -> Optional[host.PushSender]:
    """The phone-push fallback when allowed and a host process is present."""
    if CTX is None or not current.allow_push_fallback:
        return None
    return host.push


def calling_session_key() -> str:
    """The session bound to this call (slash command / hook), else ''."""
    try:
        from gateway.session_context import bound_session_key  # type: ignore
        return str(bound_session_key() or "")
    except Exception:  # noqa: BLE001
        return ""


def status() -> Dict[str, Any]:
    """Counts plus delivery diagnostics (injection permission, push config)."""
    permission = host.effective_injection_allowed(CTX) if CTX is not None else None
    diagnostics = {
        "injection_allowed": host.injection_allowed() if permission is None else permission,
        "push_configured": host.push_configured(),
    }
    try:
        return {**items.counts(), **diagnostics}
    except Exception:  # noqa: BLE001
        return {"dirty": 0, "open_items": 0, "scans": 0, "home": None, **diagnostics}


def on_session_end(session_id: str = "", **_context: Any) -> None:
    if not session_id or not settings().enabled:
        return None
    try:
        items.mark_dirty(str(session_id))
    except Exception:  # noqa: BLE001 - never break session teardown
        logger.exception("pulse-lite: on_session_end failed")
    return None

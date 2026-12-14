"""The host context this plugin copy is bound to, and everything derived from it.

`CTX` is set once by `register(ctx)`. Commands, tools and the scheduler read
settings and delivery adapters through here, so each is built one way.
"""
from __future__ import annotations

import logging
import time
from typing import Any, Dict, Optional

from . import host, paths, scan_queue, signals, store, threads
from .config import Settings

logger = logging.getLogger(__name__)

CTX: Any = None


def settings() -> Settings:
    return Settings.load(CTX)


def injector() -> Optional[host.Injector]:
    """A verified home-chat injector, or None outside a host process."""
    if CTX is None:
        return None
    return host.make_injector(CTX, host.get_home() or "")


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
    """Counts, last week's replies to sent messages, and delivery diagnostics
    (injection permission, push config)."""
    permission = host.effective_injection_allowed(CTX) if CTX is not None else None
    diagnostics = {
        "injection_allowed": host.injection_allowed() if permission is None else permission,
        "push_configured": host.push_configured(),
        "memory_backend": signals.memory_backend(paths.home(), settings().memory_source),
    }
    try:
        with store.opened() as conn:
            return {**scan_queue.counts(conn), **threads.counts(conn),
                    "home": host.home_info(conn),
                    "responses_7d": threads.outcome_summary(conn, time.time() - 7 * 86400),
                    **diagnostics}
    except Exception:  # noqa: BLE001
        return {"dirty": 0, "scans": 0, "active_threads": 0, "dormant_threads": 0,
                "planned_moves": 0, "home": None, "responses_7d": None, **diagnostics}


def on_session_end(session_id: str = "", platform: str = "", **_context: Any) -> None:
    """Queue the ended session for a scan. Cron runs (including this
    plugin's own) carry nothing to follow up and are skipped."""
    if not session_id or platform == "cron" or not settings().enabled:
        return None
    try:
        scan_queue.mark_dirty(str(session_id))
    except Exception:  # noqa: BLE001 - never break session teardown
        logger.exception("pulse-lite: on_session_end failed")
    return None


def on_session_delete(session_id: str = "", reason: str = "", deleted_ids: Any = None,
                      **_context: Any) -> None:
    """A chat the user deleted takes what pulse-lite learned from it along
    (`reason == "delete"`; archives, retention prunes and compaction are not
    a request to forget, and a vanished session already leaves the queue as
    `missing`). Runs even when pulse-lite is disabled."""
    if reason != "delete":
        return None
    ids = sorted({str(s) for s in (deleted_ids or [session_id]) if s})
    try:
        with store.transaction() as conn:
            scan_queue.forget(conn, ids)
            removed = threads.forget_sessions(conn, ids)
        if removed:
            logger.info("pulse-lite: forgot threads %s from deleted sessions", removed)
    except Exception:  # noqa: BLE001 - never break a delete
        logger.exception("pulse-lite: on_session_delete failed")
    return None

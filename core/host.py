"""Gateway adapters: the home chat, verified home-chat injection, and phone push.

Pulse-lite never talks to a push relay and never owns pairing or crypto: the
push sender goes through Hermes' outbound `push` platform, and the mobile
push plugin is the single owner of delivery. This module only checks whether
push is configured (for status) and hands text to the platform.
"""
from __future__ import annotations

import json
import logging
import time
from enum import Enum
from typing import Any, Callable, Dict, Optional

from . import hermes_state, paths, store, transcripts

logger = logging.getLogger(__name__)

ROUTE_VERIFY_SECONDS = 10.0
ROUTE_POLL_SECONDS = 0.25

INJECTION_PERMISSION_DETAIL = (
    "Gateway injection permission denied. Enable "
    "plugins.entries.pulse-lite.allow_gateway_injection for this profile."
)
INJECTION_UNVERIFIED_DETAIL = "Gateway accepted the nudge, but transcript verification was unavailable."


class InjectionOutcome(Enum):
    DELIVERED = "delivered"            # a fresh row landed in the home transcript
    UNVERIFIED = "unverified"          # accepted; the transcript could not be read
    UNAVAILABLE = "unavailable"        # refused, or accepted but never routed
    PERMISSION_DENIED = "permission_denied"

    def __bool__(self) -> bool:
        return self is InjectionOutcome.DELIVERED


Injector = Callable[[str], InjectionOutcome]
PushSender = Callable[[str], bool]


# ── home chat ─────────────────────────────────────────────────────────────────

def set_home(session_key: str) -> Dict[str, Any]:
    if not session_key:
        return {"status": "no_key"}
    try:
        with store.transaction() as conn:
            conn.execute("DELETE FROM home")
            conn.execute("INSERT INTO home(session_key, set_at) VALUES(?, ?)",
                         (session_key, time.time()))
    except Exception as exc:  # noqa: BLE001
        return {"status": "store_error", "error": str(exc)[:200]}
    return {"status": "ok", "session_key": session_key[:12] + "…"}


def get_home() -> Optional[str]:
    try:
        with store.opened() as conn:
            row = conn.execute("SELECT session_key FROM home LIMIT 1").fetchone()
    except Exception:  # noqa: BLE001
        return None
    return str(row[0]) if row and row[0] else None


def home_info(conn) -> Optional[Dict[str, Any]]:
    """The redacted home chat for status output."""
    row = conn.execute("SELECT session_key, set_at FROM home LIMIT 1").fetchone()
    return {"session_key": row[0][:12] + "…", "set_at": row[1]} if row else None


# ── injection ─────────────────────────────────────────────────────────────────

def effective_injection_allowed(ctx: Any) -> Optional[bool]:
    """The host's effective injection permission (managed settings included),
    or None when this host cannot say."""
    try:
        checker = getattr(ctx, "_gateway_injection_allowed", None)
        return checker() if callable(checker) else None
    except Exception:  # noqa: BLE001 - diagnostics must not interrupt delivery
        return None


def injection_allowed() -> bool:
    """Config-file view of the host check (`allow_gateway_injection`), for
    status outside a host process. Without it injection is silently refused."""
    return paths.plugin_entry(paths.read_config()).get("allow_gateway_injection") is True


def make_injector(ctx: Any, session_key: str) -> Injector:
    """An injector into *session_key* that verifies the routed delivery.

    `inject_message` returning True only means the gateway accepted the
    message; routing to a live session happens afterwards and can fail
    silently for a stale or offline home. Success therefore requires a fresh
    persisted row in the home transcript, whose identity is then recorded so
    later scans exclude it. Prior history never counts as a delivery.
    """
    def inject(text: str) -> InjectionOutcome:
        baseline = hermes_state.message_baseline(session_key)
        if not ctx.inject_message(text, session_key=session_key):
            if effective_injection_allowed(ctx) is False:
                logger.warning("pulse-lite: %s", INJECTION_PERMISSION_DETAIL)
                return InjectionOutcome.PERMISSION_DENIED
            return InjectionOutcome.UNAVAILABLE
        if baseline is None:
            return InjectionOutcome.UNVERIFIED
        deadline = time.monotonic() + ROUTE_VERIFY_SECONDS
        while True:
            row, readable = hermes_state.find_injected_row(session_key, text, after_rowid=baseline)
            if row is not None:
                transcripts.record_injected(row)
                return InjectionOutcome.DELIVERED
            if time.monotonic() >= deadline:
                if not readable:
                    return InjectionOutcome.UNVERIFIED
                logger.warning("pulse-lite: injection accepted but not routed to the home chat;"
                               " treating as offline")
                return InjectionOutcome.UNAVAILABLE
            time.sleep(ROUTE_POLL_SECONDS)

    return inject


def _sessionless(send: Callable[[], Any]) -> Any:
    """Run *send* outside any chat session, keeping the profile.

    A pulse-lite push belongs to no chat, but it may run inside an agent turn
    (`pulselite_nudge`) or, unbound, where Hermes' session lookups would fall
    back to the `HERMES_SESSION_ID` the last agent start left in `os.environ`.
    Either way the push would be filed under an unrelated chat instead of as
    a standalone delivery. Hermes owns this mask for its own out-of-turn
    deliveries (`mask_session_context`, Hermes 1.0.4+).
    """
    from gateway.session_context import mask_session_context  # type: ignore

    with mask_session_context():
        return send()


def push(text: str) -> bool:
    """Send *text* through the Hermes `push` platform. Never raises; False
    when the platform is missing or refuses."""
    try:
        from gateway.outbound.send import send_message_tool  # type: ignore

        raw = _sessionless(lambda: send_message_tool({"target": "push", "message": text}))
        result = json.loads(raw) if isinstance(raw, str) else raw
    except Exception:  # noqa: BLE001
        logger.exception("pulse-lite: push send failed")
        return False
    if isinstance(result, dict) and result.get("success"):
        return True
    detail = str(result.get("error") or result)[:200] if isinstance(result, dict) else "unusable result"
    logger.warning("pulse-lite: push send not accepted: %s", detail)
    return False


# ── push configuration (status only) ──────────────────────────────────────────

def push_configured() -> Optional[bool]:
    """Whether the push platform can send for this profile, as the push
    plugin itself answers it (its registered `check_fn`); None when no push
    platform is registered in this process."""
    try:
        from gateway.platform_registry import platform_registry  # type: ignore

        entry = platform_registry.get("push")
        return None if entry is None else bool(entry.check_fn())
    except Exception:  # noqa: BLE001 - a broken push plugin is not configured
        logger.debug("pulse-lite: push platform check failed", exc_info=True)
        return False

"""Gateway adapters: home-chat injection (verified) and phone push.

Pulse-lite never talks to a push relay and never owns pairing or crypto: the
push sender goes through Hermes' outbound `push` platform, and the mobile
push plugin is the single owner of delivery. This module only checks whether
push is configured (for status) and hands text to the platform.
"""
from __future__ import annotations

import json
import logging
import os
import time
from enum import Enum
from typing import Any, Callable, Optional, Tuple
from urllib.parse import urlsplit

from . import hermes_state, paths, transcripts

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


def push(text: str) -> bool:
    """Send *text* through the Hermes `push` platform. Never raises; False
    when the platform is missing or refuses."""
    try:
        from gateway.outbound.send import send_message_tool  # type: ignore
    except Exception:  # noqa: BLE001 - older host without the outbound seam
        logger.debug("pulse-lite: gateway.outbound.send unavailable; push fallback off")
        return False
    try:
        raw = send_message_tool({"target": "push", "message": text})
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

def _relay_url_usable(relay_url: str) -> bool:
    """https anywhere, plain http only to loopback (the connector's rule)."""
    try:
        parts = urlsplit(str(relay_url or "").strip())
        host = parts.hostname or ""
    except ValueError:
        return False
    return bool(host) and (parts.scheme == "https"
                           or (parts.scheme == "http" and host in {"127.0.0.1", "localhost", "::1"}))


def _dotenv(path) -> dict:
    values = {}
    try:
        for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                name, value = line.split("=", 1)
                values[name.strip()] = value.strip().strip('"').strip("'")
    except OSError:
        pass
    return values


def _push_relay_settings() -> Tuple[str, str]:
    """(relay_url, install_key) resolved the way the push plugins do:
    `platforms.push` in config.yaml, then the environment / profile `.env`,
    then the app pairing file. Values never leave this process."""
    hermes_home = paths.home()
    push_cfg = paths.section(paths.read_config(), "platforms", "push")
    url = str(push_cfg.get("relay_url") or "").strip()
    key = str(push_cfg.get("install_key") or "").strip()
    if not url or not key:
        env = _dotenv(hermes_home / ".env")
        url = url or os.environ.get("HERMES_MOBILE_PUSH_RELAY_URL") or env.get("HERMES_MOBILE_PUSH_RELAY_URL", "")
        key = key or os.environ.get("HERMES_MOBILE_PUSH_INSTALL_KEY") or env.get("HERMES_MOBILE_PUSH_INSTALL_KEY", "")
    if not url or not key:
        try:
            pairing = hermes_home / "plugin-data" / "hermes-mobile-push" / "pairing.json"
            stored = json.loads(pairing.read_text(encoding="utf-8")) or {}
            url = url or str(stored.get("relay_url") or "").strip()
            key = key or str(stored.get("install_key") or "").strip()
        except Exception:  # noqa: BLE001 - no pairing file is the common case
            pass
    return url, key


def push_configured() -> bool:
    """Whether mobile push can send for this profile (presence only)."""
    url, key = _push_relay_settings()
    return bool(key) and _relay_url_usable(url)

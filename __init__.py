"""Pulse-lite: follow-up scanner plus in-gateway scheduled nudges.

`on_session_end` marks ended sessions dirty (cron runs excluded). `scan`
extracts commitments/promises/watches with one auxiliary call. When loaded
inside a live Hermes gateway, an in-process scheduler runs `tick` on a timer
with zero outer-agent tokens and injects into the home chat via `_CTX`.
The `pulselite_tick` / `pulselite_nudge` tools and `pulse-lite` CLI remain
available for manual runs and verification.
"""
from __future__ import annotations

import json
import logging
import sys
import threading
import time
from contextlib import nullcontext
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)

_CTX = None
_TICK_LOCK = threading.Lock()
_SCHEDULER_STOP: Optional[threading.Event] = None
_SCHEDULER_THREAD: Optional[threading.Thread] = None
DEFAULT_SCHEDULER_INTERVAL_MINUTES = 20
DEFAULT_STARTUP_DELAY_SECONDS = 60.0


def _enabled() -> bool:
    if _CTX is not None:
        try:
            value = _CTX.get_config("enabled", True)
            if value in (False, "false", "off", 0):
                return False
        except Exception:  # noqa: BLE001
            pass
    return True


def _on_session_end(session_id: str = "", **_context) -> None:
    if not _enabled() or not session_id:
        return None
    try:
        from . import scanner
        scanner.mark_dirty(str(session_id))
    except Exception:  # noqa: BLE001 - never break session teardown
        logger.exception("pulse-lite: on_session_end failed")
    return None


def _calling_session_key() -> str:
    """The session bound in this call's context (slash command / hook), else ''."""
    try:
        from gateway.session_context import bound_session_key  # type: ignore
        return str(bound_session_key() or "")
    except Exception:  # noqa: BLE001
        return ""


def _cfg_int(key: str, default: int) -> int:
    if _CTX is not None:
        try:
            return int(_CTX.get_config(key, default))
        except Exception:  # noqa: BLE001
            pass
    return default


def _cfg_bool(key: str, default: bool) -> bool:
    if _CTX is not None:
        try:
            val = _CTX.get_config(key, default)
            if val in (False, "false", "off", 0):
                return False
            if val in (True, "true", "on", 1):
                return True
        except Exception:  # noqa: BLE001
            pass
    return default


def _cfg_str(key: str) -> Optional[str]:
    """Read an optional non-empty string setting from plugin config."""
    if _CTX is None:
        return None
    try:
        value = _CTX.get_config(key, None)
    except Exception:  # noqa: BLE001
        return None
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _cfg_string_list(key: str) -> Optional[list[str]]:
    """Read an optional list of relative Vault paths from plugin config."""
    if _CTX is None:
        return None
    try:
        value = _CTX.get_config(key, None)
    except Exception:  # noqa: BLE001
        return []
    if value is None:
        return None
    if not isinstance(value, (list, tuple)) or any(
        not isinstance(item, str) or not item.strip() for item in value
    ):
        return []  # explicit malformed scope fails closed
    return [item.strip() for item in value]


def _do_nudge(limit: int = 3) -> Dict[str, Any]:
    """Compose/inject a nudge and record one ledger event (source='nudge').

    Best-effort observability, mirroring scanner.tick()'s wrapper: the
    ledger must never change the outcome.
    """
    try:
        result = _do_nudge_impl(limit=limit)
    except Exception as exc:  # noqa: BLE001 - record, then preserve behaviour
        try:
            from . import scanner
            scanner.record_tick_event(
                {"status": "error", "detail": str(exc)[:500]}, source="nudge")
        except Exception:  # noqa: BLE001
            logger.warning("pulse-lite: failed to record nudge event", exc_info=True)
        raise
    try:
        from . import scanner
        scanner.record_tick_event(result, source="nudge")
    except Exception:  # noqa: BLE001
        logger.warning("pulse-lite: failed to record nudge event", exc_info=True)
    return result


def _do_nudge_impl(limit: int = 3) -> Dict[str, Any]:
    """Compose the organic nudge and inject it into the home chat (path A)."""
    from . import scanner, serendipity
    digest = scanner.build_digest(
        limit=limit,
        organic=True,
        min_score=_cfg_int("min_score", 7),
        serendipity_enabled=_cfg_bool("serendipity_enabled", True),
        vault_path=_cfg_str("vault_path"),
        vault_include_paths=_cfg_string_list("vault_include_paths"),
    )
    if digest.get("status") in ("empty", "gated_silent"):
        return {"status": "empty",
                "detail": digest.get("detail") or "nothing worth interrupting for",
                "score": digest.get("score"), "reason": digest.get("reason") or "",
                "candidate_count": digest.get("candidate_count") or 0,
                "candidate": digest.get("candidate") or ""}
    if digest.get("status") != "ok":
        return {"status": "empty",
                "detail": digest.get("detail") or "no approved nudge",
                "score": digest.get("score"), "reason": digest.get("reason") or "",
                "candidate_count": digest.get("candidate_count") or 0,
                "candidate": digest.get("candidate") or ""}
    meta = {
        "item_ids": digest.get("item_ids") or [],
        "score": digest.get("score"),
        "reason": digest.get("reason") or "",
        "candidate_count": digest.get("candidate_count") or 0,
        "candidate": digest.get("candidate") or "",
        "message": digest.get("text") or "",
    }
    home = scanner.get_home()
    if not home:
        return {"status": "no_home",
                "detail": "run /pulselite home in the chat first",
                "digest": digest["text"], **meta}
    if _CTX is None:
        return {"status": "no_ctx", "detail": "no gateway context",
                "digest": digest["text"], **meta}
    try:
        injector = _make_injector()
        outcome = injector(digest["text"]) if injector else scanner.InjectionOutcome.UNAVAILABLE
    except Exception as exc:  # noqa: BLE001
        logger.exception("pulse-lite: inject failed")
        return {"status": "error", "detail": str(exc)[:200],
                "digest": digest["text"], **meta}
    if outcome is scanner.InjectionOutcome.UNVERIFIED:
        return {"status": "deferred", "detail": scanner.INJECTION_UNVERIFIED_DETAIL, **meta}
    if not outcome:
        if outcome is scanner.InjectionOutcome.PERMISSION_DENIED:
            return {"status": "permission_denied",
                    "detail": scanner.INJECTION_PERMISSION_DETAIL,
                    "digest": digest["text"], **meta}
        return {"status": "not_live",
                "detail": "home chat has no live session; not delivered",
                "digest": digest["text"], **meta}
    scanner.mark_delivered(digest.get("item_ids") or [])
    if digest.get("signal_key"):
        try:
            conn = scanner.connect()
            try:
                serendipity.mark_signal_seen(conn, str(digest["signal_key"]))
                conn.commit()
            finally:
                conn.close()
        except Exception:  # noqa: BLE001
            pass
    return {"status": "delivered", "count": digest["count"],
            "text": digest.get("text") or "", **meta}


def _nudge_tool(args: Dict[str, Any] = None) -> str:
    import json as _json
    try:
        limit = int((args or {}).get("limit", 3) or 3)
    except (TypeError, ValueError):
        limit = 3
    return _json.dumps(_do_nudge(limit=min(max(limit, 1), 5)), default=str)


ROUTE_VERIFY_SECONDS = 10.0


def _session_message_baseline(session_key: str) -> tuple[Optional[int], bool]:
    """Capture the current max message rowid for *session_key* before injecting.

    Returns ``(max_rowid, ok)``. ``ok=False`` means ``state.db`` could not be read.
    """
    if not session_key:
        return None, False
    try:
        import sqlite3

        from . import scanner

        conn = sqlite3.connect(f"file:{scanner.home() / 'state.db'}?mode=ro", uri=True, timeout=5)
        try:
            row = conn.execute(
                "SELECT COALESCE(MAX(m.rowid), 0)"
                " FROM messages m JOIN sessions s ON s.id = m.session_id"
                " WHERE s.session_key = ?",
                (session_key,),
            ).fetchone()
        finally:
            conn.close()
        return int(row[0] or 0) if row else 0, True
    except Exception:  # noqa: BLE001
        return None, False


def _find_fresh_injected_row(
    session_key: str,
    text: str,
    *,
    after_rowid: int,
) -> tuple[Optional[Dict[str, Any]], bool]:
    """Locate the newly persisted user-role row for this injection in ``state.db``.

    Matches only rows strictly after *after_rowid* with exact text, preferring
    Hermes durable gateway metadata (``platform_message_id`` and ``display_kind``)
    when present so pre-existing history or concurrent human turns are never
    mistaken for a routed delivery.
    """
    if not session_key or not text:
        return None, False
    try:
        import sqlite3

        from . import scanner

        expected = text.strip()
        conn = sqlite3.connect(f"file:{scanner.home() / 'state.db'}?mode=ro", uri=True, timeout=5)
        try:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(messages)").fetchall()}
            row_id_expr = "m.id" if "id" in cols else "m.rowid"
            pmid_expr = "m.platform_message_id" if "platform_message_id" in cols else "NULL"
            dk_expr = "m.display_kind" if "display_kind" in cols else "NULL"
            uid_expr = "m.message_uid" if "message_uid" in cols else "NULL"
            rows = conn.execute(
                f"SELECT {row_id_expr}, m.session_id, m.content, {pmid_expr}, {dk_expr}, {uid_expr}"
                " FROM messages m JOIN sessions s ON s.id = m.session_id"
                " WHERE s.session_key = ? AND m.role = 'user' AND m.rowid > ?"
                " ORDER BY m.rowid ASC",
                (session_key, after_rowid),
            ).fetchall()
        finally:
            conn.close()
        metadata_supported = "platform_message_id" in cols or "display_kind" in cols
        for row_id, msg_sid, content, pmid, display_kind, uid in rows:
            if str(content or "").strip() != expected:
                continue
            pmid_str = str(pmid).strip() if isinstance(pmid, str) and pmid.strip() else None
            if pmid_str is not None:
                pinned_key = scanner._parse_pulse_lite_gateway_pmid(pmid_str)
                if pinned_key is None or (pinned_key and pinned_key != session_key):
                    continue
            elif metadata_supported and display_kind != "internal_notification":
                continue
            return {
                "session_id": str(msg_sid or ""),
                "row_id": int(row_id),
                "platform_message_id": pmid_str,
                "message_uid": str(uid).strip() if isinstance(uid, str) and uid.strip() else None,
                "session_key": session_key,
            }, True
        return None, True
    except Exception:  # noqa: BLE001
        return None, False


def _effective_injection_allowed(ctx: Any) -> Optional[bool]:
    """Ask Hermes for the plugin's effective permission, including managed settings."""
    try:
        checker = getattr(ctx, "_gateway_injection_allowed", None)
        return checker() if callable(checker) else None
    except Exception:  # noqa: BLE001 - diagnostics must not interrupt delivery fallback
        return None


def _make_injector():
    """A home-chat injector bound to this plugin's context, or None outside a host process.

    ``inject_message`` returns True when the gateway merely *accepts* the injection;
    routing to a live session happens asynchronously and can silently fail (“not routed”
    in the gateway log) for a stale/offline home session. Verify a fresh persisted row
    actually lands in the home transcript before reporting success, and record that
    scoped row identity for scan exclusion, so an offline home falls back instead of a
    false “delivered” and prior history never triggers a false positive.
    """
    ctx = _CTX
    if ctx is None:
        return None
    from . import scanner
    key = scanner.get_home() or ""

    def _inject(text: str) -> scanner.InjectionOutcome:
        payload = scanner.format_gateway_nudge(text)
        baseline_rowid, db_ok = _session_message_baseline(key)
        if not ctx.inject_message(payload, session_key=key):
            if _effective_injection_allowed(ctx) is False:
                logger.warning("pulse-lite: %s", scanner.INJECTION_PERMISSION_DETAIL)
                return scanner.InjectionOutcome.PERMISSION_DENIED
            return scanner.InjectionOutcome.UNAVAILABLE
        if not db_ok or baseline_rowid is None:
            return scanner.InjectionOutcome.UNVERIFIED
        deadline = time.monotonic() + ROUTE_VERIFY_SECONDS
        while True:
            matched, poll_ok = _find_fresh_injected_row(
                key, payload, after_rowid=baseline_rowid
            )
            if matched is not None:
                scanner.record_injected(matched)
                return scanner.InjectionOutcome.DELIVERED
            if time.monotonic() >= deadline:
                if not poll_ok:
                    return scanner.InjectionOutcome.UNVERIFIED
                logger.warning(
                    "pulse-lite: injection accepted but not routed to the home chat; treating as offline"
                )
                return scanner.InjectionOutcome.UNAVAILABLE
            time.sleep(0.25)

    return _inject


def _make_push_sender():
    """A phone-push sender through Hermes' outbound `push` platform, or None outside a host process.

    Goes through ``send_message_tool(target="push")`` so the mobile push plugin
    owns the relay, sealed previews, dedupe and delivery transcripts; pulse-lite
    never talks to the relay itself. Returns False (never raises) when the push
    platform is absent or refuses, so tick() falls through to its Bot Chat /
    deferred paths.
    """
    if _CTX is None:
        return None

    def _push(text: str) -> bool:
        try:
            from gateway.outbound.send import send_message_tool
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
        detail = str((result or {}).get("error") or result)[:200] if isinstance(result, dict) else "unusable result"
        logger.warning("pulse-lite: push send not accepted: %s", detail)
        return False

    return _push


def _push_sender_or_none():
    """The push sender when `allow_push_fallback` is on (default), else None."""
    if not _cfg_bool("allow_push_fallback", True):
        return None
    return _make_push_sender()


def _tick_tool(args: Dict[str, Any] = None) -> str:
    """Scheduled pass (cron agent turn, runs in-gateway): scan + gates + inject.

    Returns a JSON string: delivered / not_live (+digest for the fallback
    channel) / deferred / empty / quiet / capped / no_home / error. The caller prints
    ``digest`` as its own output exactly when status is not_live, so cron
    delivery carries it.
    """
    import json as _json
    from . import scanner
    try:
        limit = int((args or {}).get("limit", 3) or 3)
    except (TypeError, ValueError):
        limit = 3
    min_score = _cfg_int("min_score", 7)
    allow_bot_chat_fallback = _cfg_bool("allow_bot_chat_fallback", True)
    max_nudges = _cfg_int("max_nudges_per_day", scanner.MAX_NUDGES_PER_DAY)
    serendipity_enabled = _cfg_bool("serendipity_enabled", True)
    vault_path = _cfg_str("vault_path")
    vault_include_paths = _cfg_string_list("vault_include_paths")
    spontaneous_jitter = _cfg_bool("spontaneous_jitter", True)
    result = scanner.tick(
        scan_limit=min(max(limit, 1), 5), inject=_make_injector(),
        min_score=min_score, max_nudges=max_nudges,
        allow_bot_chat_fallback=allow_bot_chat_fallback,
        serendipity_enabled=serendipity_enabled,
        vault_path=vault_path,
        vault_include_paths=vault_include_paths,
        spontaneous_jitter=spontaneous_jitter,
        push_send=_push_sender_or_none(),
    )
    return _json.dumps(result, default=str)


def _slash(raw_args: str = "") -> str:
    words = (raw_args or "").strip().split()
    if words and words[0] == "home":
        return _cmd_home()
    if words and words[0] == "digest":
        return _cmd_digest_text()
    if words and words[0] in ("nudge-now", "nudge"):
        result = _do_nudge()
        if result.get("status") == "delivered":
            return f"Pulse-lite: nudge delivered to the home chat ({result['count']} items)."
        if result.get("status") == "empty":
            return "Pulse-lite: nothing open — no nudge sent."
        return f"Pulse-lite: not delivered ({result.get('status')}: {result.get('detail')})."
    if words and words[0] == "done" and len(words) > 1:
        return _cmd_done(words[1])
    if words and words[0] == "snooze" and len(words) > 1:
        days = int(words[2]) if len(words) > 2 and words[2].isdigit() else 3
        return _cmd_snooze(words[1], days)
    if words and words[0] in ("liked", "meh"):
        topic = " ".join(words[1:]).strip()
        from . import scanner
        scanner.record_vote(words[0], topic=topic)
        return f"Pulse-lite: noted '{words[0]}' feedback" + (f" for '{topic}'." if topic else ".")
    try:
        from . import scanner
        info = scanner.status(permission_allowed=_effective_injection_allowed(_CTX))
    except Exception as exc:  # noqa: BLE001
        return f"pulse-lite: {exc}"
    home = "set" if info.get("home") else "not set (run /pulselite home here)"
    diag = []
    if not info.get("injection_allowed"):
        diag.append("gateway injection NOT allowed for this profile "
                    "(set plugins.entries.pulse-lite.allow_gateway_injection: true)")
    if not info.get("push_configured"):
        diag.append("mobile push NOT configured for this profile "
                    "(HERMES_MOBILE_PUSH_RELAY_URL / HERMES_MOBILE_PUSH_INSTALL_KEY in .env)")
    suffix = f"\nPulse-lite warning: {'; '.join(diag)}." if diag else ""
    return (
        f"Pulse-lite (read-only): {info['dirty']} sessions waiting, "
        f"{info['open_items']} open items, {info['scans']} scanned, home {home}.{suffix}"
    )


def _cmd_home() -> str:
    key = _calling_session_key()
    if not key:
        return ("pulse-lite: couldn't see this chat's session key from here. "
                "Run /pulselite home from Desktop or CLI with the chat open.")
    try:
        from . import scanner
        result = scanner.set_home(key)
    except Exception as exc:  # noqa: BLE001
        return f"pulse-lite: {exc}"
    if result.get("status") != "ok":
        return f"pulse-lite: home not set ({result.get('status')})."
    return ("Pulse-lite home set to this chat. Proactive nudges will be "
            "offered here first, Telegram only if this chat isn't live.")


def _cmd_done(raw_id: str) -> str:
    try:
        item_id = int(raw_id)
    except (TypeError, ValueError):
        return "pulse-lite: give an item id, e.g. /pulselite done 3 (see /pulselite digest)."
    try:
        from . import scanner
        result = scanner.close_item(item_id)
    except Exception as exc:  # noqa: BLE001
        return f"pulse-lite: {exc}"
    if result.get("status") == "ok":
        return f"Pulse-lite: item {item_id} closed — it won't be nudged again."
    return f"Pulse-lite: item {item_id} not found (already closed?)."


def _cmd_digest_text() -> str:
    try:
        from . import scanner
        digest = scanner.build_digest(
            min_score=_cfg_int("min_score", 7),
            serendipity_enabled=_cfg_bool("serendipity_enabled", True),
            vault_path=_cfg_str("vault_path"),
            vault_include_paths=_cfg_string_list("vault_include_paths"),
        )
    except Exception as exc:  # noqa: BLE001
        return f"pulse-lite: {exc}"
    if digest.get("status") in ("empty", "gated_silent"):
        return f"Pulse-lite: quiet ({digest.get('detail') or 'nothing worth interrupting for'})."
    return digest["text"]


def _cmd_snooze(raw_id: str, days: int = 3) -> str:
    try:
        item_id = int(raw_id)
    except (TypeError, ValueError):
        return "pulse-lite: give an item id, e.g. /pulselite snooze 3 5"
    try:
        from . import scanner
        result = scanner.snooze_item(item_id, days=days)
    except Exception as exc:  # noqa: BLE001
        return f"pulse-lite: {exc}"
    if result.get("status") == "ok":
        return f"Pulse-lite: item {item_id} snoozed for {days}d."
    return f"pulse-lite: item {item_id} not found."


def _setup_cli(subparser) -> None:
    subs = subparser.add_subparsers(dest="pulselite_command")
    status_p = subs.add_parser("status", help="Dirty sessions, open items, scan count")
    status_p.add_argument("--json", action="store_true")
    scan_p = subs.add_parser("scan", help="Scan one ended session (one cheap LLM call)")
    scan_p.add_argument("session_id", nargs="?", default="")
    scan_p.add_argument("--json", action="store_true")
    items_p = subs.add_parser("items", help="List recent extracted items")
    items_p.add_argument("--limit", type=int, default=20)
    items_p.add_argument("--status", default="open",
                         choices=["open", "all", "delivered", "done", "cancelled"],
                         help="Which items to show (default: open)")
    items_p.add_argument("--json", action="store_true")
    home_p = subs.add_parser("home", help="Set the home chat (run from an open chat; stores its session key)")
    home_p.add_argument("session_key", nargs="?", default="")
    home_p.add_argument("--json", action="store_true")
    digest_p = subs.add_parser("digest", help="Compose the nudge text from open items (read-only)")
    digest_p.add_argument("--limit", type=int, default=3)
    digest_p.add_argument("--json", action="store_true")
    nudge_p = subs.add_parser("nudge-now", help="Inject the digest into the home chat now (needs live gateway)")
    nudge_p.add_argument("--limit", type=int, default=3)
    nudge_p.add_argument("--json", action="store_true")
    done_p = subs.add_parser("done", help="Close an item so it is never nudged")
    done_p.add_argument("item_id", type=int)
    done_p.add_argument("--json", action="store_true")
    tick_p = subs.add_parser("tick", help="Scheduled pass from CLI. Default: dry-run (no injector: never sends, never counts). --emit: real pass for script-only cron jobs (prints only the fallback digest; empty output = silent)")
    tick_p.add_argument("--limit", type=int, default=3)
    tick_p.add_argument("--emit", action="store_true")
    tick_p.add_argument("--json", action="store_true")
    funnel_p = subs.add_parser("funnel", help="Aggregate recent tick outcomes (why ticks were silent or sent)")
    funnel_p.add_argument("--hours", type=int, default=24)
    funnel_p.add_argument("--json", action="store_true")
    feedback_p = subs.add_parser("feedback", help="User verdicts on past ticks (worth_it / good_silent / ...), joined with what was sent or considered — eval export")
    feedback_p.add_argument("--limit", type=int, default=50)
    feedback_p.add_argument("--json", action="store_true")
    subparser.set_defaults(func=_handle_cli)


def _handle_cli(args) -> None:
    from . import scanner
    cmd = getattr(args, "pulselite_command", None) or "status"
    as_json = bool(getattr(args, "json", False))
    if cmd == "scan":
        session_id = (getattr(args, "session_id", "") or "").strip()
        expected_ended_at = None
        if not session_id:
            waiting = scanner.dirty_list(limit=1)
            if not waiting:
                sys.stdout.write(json.dumps({"status": "nothing_dirty"}) + "\n")
                return
            session_id = waiting[0]["session_id"]
            expected_ended_at = waiting[0]["ended_at"]
        # One scan runs the export plus one auxiliary call; do it off the
        # CLI thread only when inside a gateway event loop.
        result = scanner.scan_session(session_id, expected_ended_at=expected_ended_at)
        sys.stdout.write(json.dumps(result, default=str) + "\n")
        return
    if cmd == "items":
        payload = {"items": scanner.recent_items(limit=int(getattr(args, "limit", 20) or 20),
                                                  status=str(getattr(args, "status", "open") or "open"))}
        if as_json or True:
            sys.stdout.write(json.dumps(payload, default=str) + "\n")
        return
    if cmd == "home":
        session_key = (getattr(args, "session_key", "") or "").strip() or _calling_session_key()
        if not session_key:
            sys.stdout.write(json.dumps({"status": "no_key",
                "hint": "run from an open chat, or pass the session key explicitly"}) + "\n")
            return
        sys.stdout.write(json.dumps(scanner.set_home(session_key), default=str) + "\n")
        return
    if cmd == "digest":
        payload = scanner.build_digest(
            limit=int(getattr(args, "limit", 3) or 3),
            min_score=_cfg_int("min_score", 7),
            serendipity_enabled=_cfg_bool("serendipity_enabled", True),
            vault_path=_cfg_str("vault_path"),
            vault_include_paths=_cfg_string_list("vault_include_paths"),
        )
        sys.stdout.write(json.dumps(payload, default=str) + "\n")
        return
    if cmd == "nudge-now":
        sys.stdout.write(json.dumps(
            _do_nudge(limit=int(getattr(args, "limit", 3) or 3)), default=str) + "\n")
        return
    if cmd == "done":
        sys.stdout.write(json.dumps(
            scanner.close_item(int(getattr(args, "item_id", 0))), default=str) + "\n")
        return
    if cmd == "tick":
        if getattr(args, "emit", False):
            # Script-only cron mode: real injector when a host context exists,
            # plugin config honoured, stdout carries only what cron delivery
            # should send (the fallback digest); empty stdout = stay silent.
            limit = int(getattr(args, "limit", 3) or 3)
            result = scanner.tick(
                scan_limit=min(max(limit, 1), 5), inject=_make_injector() or (lambda text: False),
                min_score=_cfg_int("min_score", 7),
                allow_bot_chat_fallback=_cfg_bool("allow_bot_chat_fallback", True),
                max_nudges=_cfg_int("max_nudges_per_day", scanner.MAX_NUDGES_PER_DAY),
                serendipity_enabled=_cfg_bool("serendipity_enabled", True),
                vault_path=_cfg_str("vault_path"),
                vault_include_paths=_cfg_string_list("vault_include_paths"),
                spontaneous_jitter=_cfg_bool("spontaneous_jitter", True),
                push_send=_push_sender_or_none())
            if as_json:
                sys.stdout.write(json.dumps(result, default=str) + "\n")
            elif result.get("status") in ("not_live", "no_injector") and result.get("digest"):
                sys.stdout.write(str(result["digest"]) + "\n")
            return
        sys.stdout.write(json.dumps(
            scanner.tick(scan_limit=int(getattr(args, "limit", 3) or 3),
                         vault_path=_cfg_str("vault_path"),
                         vault_include_paths=_cfg_string_list("vault_include_paths"),
                         inject=None), default=str) + "\n")
        return
    if cmd == "funnel":
        sys.stdout.write(json.dumps(
            scanner.funnel(hours=int(getattr(args, "hours", 24) or 24)),
            default=str) + "\n")
        return
    if cmd == "feedback":
        sys.stdout.write(json.dumps(
            {"feedback": scanner.tick_feedback_list(
                limit=int(getattr(args, "limit", 50) or 50))},
            default=str) + "\n")
        return
    payload = scanner.status(permission_allowed=_effective_injection_allowed(_CTX))
    sys.stdout.write(json.dumps(payload) + "\n")


def _is_gateway_process(ctx: Any) -> bool:
    """True when running inside the long-lived Hermes gateway process."""
    manager = getattr(ctx, "_manager", None)
    if getattr(manager, "has_gateway_message_injector", False):
        return True
    return len(sys.argv) > 1 and "gateway" in sys.argv[1:3]


def _run_scheduled_tick() -> Optional[Dict[str, Any]]:
    """Run one in-gateway tick with zero outer-agent tokens."""
    if not _enabled() or _CTX is None:
        return None
    manager = getattr(_CTX, "_manager", None)
    if manager is not None and not getattr(manager, "has_gateway_message_injector", False):
        logger.debug("pulse-lite: gateway injector not ready yet; skipping scheduled tick")
        return None
    if not _TICK_LOCK.acquire(blocking=False):
        logger.debug("pulse-lite: previous scheduled tick still running; skipping")
        return None
    try:
        from . import scanner
        # A scheduler thread starts outside the per-turn profile and credential scope.
        try:
            from agent.runtime_scope import bind_profile_scope
        except ImportError:
            profile_scope = nullcontext()
        else:
            profile_scope = bind_profile_scope(scanner.home())
        with profile_scope:
            result = scanner.tick(
                scan_limit=3,
                inject=_make_injector(),
                min_score=_cfg_int("min_score", 7),
                max_nudges=_cfg_int("max_nudges_per_day", scanner.MAX_NUDGES_PER_DAY),
                allow_bot_chat_fallback=False,
                serendipity_enabled=_cfg_bool("serendipity_enabled", True),
                vault_path=_cfg_str("vault_path"),
                vault_include_paths=_cfg_string_list("vault_include_paths"),
                spontaneous_jitter=_cfg_bool("spontaneous_jitter", True),
                push_send=_push_sender_or_none(),
            )
        status = result.get("status", "unknown")
        if status == "quiet":
            logger.debug("pulse-lite: scheduled tick -> quiet")
        else:
            logger.info("pulse-lite: scheduled tick -> %s (%s)", status, result.get("detail") or "")
        return result
    finally:
        _TICK_LOCK.release()


def _scheduler_loop(stop_event: threading.Event, interval_seconds: float, startup_delay: float) -> None:
    if startup_delay > 0 and stop_event.wait(startup_delay):
        return
    while not stop_event.is_set():
        try:
            _run_scheduled_tick()
        except Exception:  # noqa: BLE001 - keep scheduler alive across transient errors
            logger.exception("pulse-lite: scheduled tick failed")
        if stop_event.wait(interval_seconds):
            break


def _stop_scheduler() -> None:
    global _SCHEDULER_STOP, _SCHEDULER_THREAD
    stop_event = _SCHEDULER_STOP
    thread = _SCHEDULER_THREAD
    _SCHEDULER_STOP = None
    _SCHEDULER_THREAD = None
    if stop_event is not None:
        stop_event.set()
    if thread is not None and thread is not threading.current_thread():
        thread.join(timeout=2.0)


def _start_scheduler(ctx: Any, *, startup_delay: float = DEFAULT_STARTUP_DELAY_SECONDS) -> bool:
    global _SCHEDULER_STOP, _SCHEDULER_THREAD
    _stop_scheduler()
    if not _cfg_bool("scheduler_enabled", True) or not _is_gateway_process(ctx):
        return False
    interval_minutes = max(5, min(_cfg_int("scheduler_interval_minutes", DEFAULT_SCHEDULER_INTERVAL_MINUTES), 1440))
    stop_event = threading.Event()
    thread = threading.Thread(
        target=_scheduler_loop,
        args=(stop_event, float(interval_minutes * 60), float(startup_delay)),
        name="pulse-lite-scheduler",
        daemon=True,
    )
    _SCHEDULER_STOP = stop_event
    _SCHEDULER_THREAD = thread
    thread.start()
    logger.info("pulse-lite: started in-gateway scheduler (every %dm)", interval_minutes)
    return True


def register(ctx) -> None:
    global _CTX
    _CTX = ctx
    ctx.register_hook("on_session_end", _on_session_end)
    ctx.register_command("pulselite", handler=_slash, description="Pulse-lite scanner and nudges (read-only until home is set)")
    ctx.register_tool(
        name="pulselite_nudge",
        toolset="pulse-lite",
        schema={"name": "pulselite_nudge",
                "description": "Deliver open follow-ups into the home chat (path A). Composes the digest and injects it; returns delivered / not_live / no_home / empty. Never sends anywhere else.",
                "parameters": {"type": "object",
                               "properties": {"limit": {"type": "integer", "default": 3}},
                               "required": []}},
        handler=_nudge_tool,
        description="Deliver open follow-ups into the home chat",
    )
    ctx.register_tool(
        name="pulselite_tick",
        toolset="pulse-lite",
        schema={"name": "pulselite_tick",
                "description": "Scheduled pulse-lite pass: scan up to `limit` sessions, apply delivery gates, and inject into the home chat (or push to the phone when the home chat is offline). If the result is not_live, the digest is available for Bot Chat fallback. For all other results, including delivered, pushed and deferred, reply with [SILENT]. Call once per run.",
                "parameters": {"type": "object",
                               "properties": {"limit": {"type": "integer", "default": 3}},
                               "required": []}},
        handler=_tick_tool,
        description="Scheduled pulse-lite pass (scan + gates + inject)",
    )
    try:
        ctx.register_cli_command(
            name="pulse-lite",
            help="Pulse-lite read-only follow-up scanner",
            setup_fn=_setup_cli,
            handler_fn=_handle_cli,
        )
    except AttributeError:
        # Older host without register_cli_command: slash command still works.
        logger.info("pulse-lite: no register_cli_command on this host")
    if hasattr(ctx, "on_unload"):
        ctx.on_unload(_stop_scheduler)
    _start_scheduler(ctx)

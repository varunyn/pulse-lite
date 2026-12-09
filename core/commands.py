"""User-facing entry points: the `/pulselite` slash command, the
`hermes pulse-lite` CLI, and the `pulselite_*` tool handlers."""
from __future__ import annotations

import dataclasses
import json
import sys
from typing import Any, Callable, Dict, Optional

from . import engine, extraction, host, items, ledger, runtime


def _clamp_limit(raw: Any, default: int = 3, high: int = 5) -> int:
    try:
        return min(max(int(raw or default), 1), high)
    except (TypeError, ValueError):
        return default


def _dump(payload: Any) -> str:
    return json.dumps(payload, default=str)


# ── tools ─────────────────────────────────────────────────────────────────────

def nudge_tool(args: Optional[Dict[str, Any]] = None) -> str:
    """`pulselite_nudge`: compose now and deliver into the home chat only."""
    return _dump(engine.nudge(runtime.settings(), inject=runtime.injector()))


def tick_tool(args: Optional[Dict[str, Any]] = None) -> str:
    """`pulselite_tick`: one scheduled pass. The caller prints `digest` exactly
    when status is not_live (Bot Chat handoff) and stays silent otherwise."""
    settings = runtime.settings()
    return _dump(engine.tick(settings, inject=runtime.injector(),
                             push_send=runtime.push_sender(settings),
                             scan_limit=_clamp_limit((args or {}).get("limit"))))


# ── slash command ─────────────────────────────────────────────────────────────

def _guarded(run: Callable[[], str]) -> str:
    try:
        return run()
    except Exception as exc:  # noqa: BLE001 - a slash command reports, never raises
        return f"pulse-lite: {exc}"


def _parse_id(raw: str) -> Optional[int]:
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def _cmd_home() -> str:
    key = runtime.calling_session_key()
    if not key:
        return ("pulse-lite: couldn't see this chat's session key from here. "
                "Run /pulselite home from Desktop or CLI with the chat open.")
    result = items.set_home(key)
    if result.get("status") != "ok":
        return f"pulse-lite: home not set ({result.get('status')})."
    return ("Pulse-lite home set to this chat. Proactive nudges will arrive here; "
            "when this chat isn't live they go to your phone if push is set up.")


def _cmd_digest() -> str:
    digest = engine.compose(runtime.settings())
    if digest["status"] != "ok":
        return f"Pulse-lite: quiet ({digest.get('detail') or 'nothing worth interrupting for'})."
    return digest["text"]


def _cmd_nudge() -> str:
    result = engine.nudge(runtime.settings(), inject=runtime.injector())
    if result.get("status") == "delivered":
        return "Pulse-lite: nudge delivered to the home chat."
    if result.get("status") == "empty":
        return f"Pulse-lite: nothing worth sending ({result.get('detail')})."
    return f"Pulse-lite: not delivered ({result.get('status')}: {result.get('detail')})."


def _cmd_done(raw_id: str) -> str:
    item_id = _parse_id(raw_id)
    if item_id is None:
        return "pulse-lite: give an item id, e.g. /pulselite done 3 (see `hermes pulse-lite items`)."
    if items.close_item(item_id).get("status") == "ok":
        return f"Pulse-lite: item {item_id} closed — it won't be nudged again."
    return f"Pulse-lite: item {item_id} not found (already closed?)."


def _cmd_snooze(raw_id: str, raw_days: str) -> str:
    item_id = _parse_id(raw_id)
    if item_id is None:
        return "pulse-lite: give an item id, e.g. /pulselite snooze 3 5"
    days = int(raw_days) if raw_days.isdigit() else 3
    if items.snooze_item(item_id, days=days).get("status") == "ok":
        return f"Pulse-lite: item {item_id} snoozed for {days}d."
    return f"pulse-lite: item {item_id} not found."


def _cmd_vote(vote: str, topic: str) -> str:
    items.record_vote(vote, topic=topic)
    return f"Pulse-lite: noted '{vote}' feedback" + (f" for '{topic}'." if topic else ".")


def _cmd_status() -> str:
    info = runtime.status()
    home = "set" if info.get("home") else "not set (run /pulselite home here)"
    warnings = []
    if not info.get("injection_allowed"):
        warnings.append("gateway injection NOT allowed for this profile "
                        "(set plugins.entries.pulse-lite.allow_gateway_injection: true)")
    if not info.get("push_configured"):
        warnings.append("mobile push NOT configured for this profile "
                        "(HERMES_MOBILE_PUSH_RELAY_URL / HERMES_MOBILE_PUSH_INSTALL_KEY in .env)")
    suffix = f"\nPulse-lite warning: {'; '.join(warnings)}." if warnings else ""
    return (f"Pulse-lite (read-only): {info['dirty']} sessions waiting, "
            f"{info['open_items']} open items, {info['scans']} scanned, home {home}.{suffix}")


def slash(raw_args: str = "") -> str:
    words = (raw_args or "").strip().split()
    command, rest = (words[0], words[1:]) if words else ("", [])
    if command == "home":
        return _guarded(_cmd_home)
    if command == "digest":
        return _guarded(_cmd_digest)
    if command in ("nudge-now", "nudge"):
        return _guarded(_cmd_nudge)
    if command == "done" and rest:
        return _guarded(lambda: _cmd_done(rest[0]))
    if command == "snooze" and rest:
        return _guarded(lambda: _cmd_snooze(rest[0], rest[1] if len(rest) > 1 else ""))
    if command in items.VOTES:
        return _guarded(lambda: _cmd_vote(command, " ".join(rest).strip()))
    return _guarded(_cmd_status)


# ── CLI ───────────────────────────────────────────────────────────────────────

def setup_cli(subparser) -> None:
    subs = subparser.add_subparsers(dest="pulselite_command")
    subs.add_parser("status", help="Dirty sessions, open items, scan count, delivery diagnostics")
    scan_p = subs.add_parser("scan", help="Scan one ended session (one cheap LLM call)")
    scan_p.add_argument("session_id", nargs="?", default="")
    items_p = subs.add_parser("items", help="List recent extracted items")
    items_p.add_argument("--limit", type=int, default=20)
    items_p.add_argument("--status", default="open", choices=["all", *items.ITEM_STATUSES],
                         help="Which items to show (default: open)")
    home_p = subs.add_parser("home", help="Set the home chat (run from an open chat; stores its session key)")
    home_p.add_argument("session_key", nargs="?", default="")
    subs.add_parser("digest", help="Compose the nudge text through the decision gate (sends nothing)")
    subs.add_parser("nudge-now", help="Compose and inject into the home chat now (needs a live gateway)")
    done_p = subs.add_parser("done", help="Close an item so it is never nudged")
    done_p.add_argument("item_id", type=int)
    tick_p = subs.add_parser(
        "tick", help="Scheduled pass. Default: dry run (never sends, never counts). --emit: real "
                     "pass for script-only cron jobs (prints only the fallback digest; empty output = silent)")
    tick_p.add_argument("--limit", type=int, default=3)
    tick_p.add_argument("--emit", action="store_true")
    funnel_p = subs.add_parser("funnel", help="Aggregate recent tick outcomes (why ticks were silent or sent)")
    funnel_p.add_argument("--hours", type=int, default=24)
    feedback_p = subs.add_parser("feedback", help="User verdicts on past ticks joined with what was "
                                                  "sent or considered (eval export)")
    feedback_p.add_argument("--limit", type=int, default=50)
    for parser in subs.choices.values():
        parser.add_argument("--json", action="store_true", help="JSON output (the default for all but tick --emit)")
    subparser.set_defaults(func=handle_cli)


def _cli_scan(args) -> Any:
    session_id = (getattr(args, "session_id", "") or "").strip()
    expected_ended_at = None
    if not session_id:
        waiting = items.dirty_list(limit=1)
        if not waiting:
            return {"status": "nothing_dirty"}
        session_id, expected_ended_at = waiting[0]["session_id"], waiting[0]["ended_at"]
    return extraction.scan_session(session_id, transcript_chars=runtime.settings().transcript_chars,
                                   expected_ended_at=expected_ended_at)


def _cli_home(args) -> Any:
    session_key = (getattr(args, "session_key", "") or "").strip() or runtime.calling_session_key()
    if not session_key:
        return {"status": "no_key", "hint": "run from an open chat, or pass the session key explicitly"}
    return items.set_home(session_key)


def _cli_tick(args) -> Optional[Any]:
    settings = runtime.settings()
    limit = _clamp_limit(getattr(args, "limit", 3))
    if not getattr(args, "emit", False):
        # Dry run: no injector, so nothing is sent and no slot is spent; the
        # would-be message comes back as `digest` (status no_injector).
        preview = dataclasses.replace(settings, allow_bot_chat_fallback=True)
        return engine.tick(preview, inject=None, scan_limit=limit)
    # Script-only cron mode: stdout carries only what cron delivery should
    # send (the fallback digest); empty stdout means stay silent.
    result = engine.tick(
        settings,
        inject=runtime.injector() or (lambda text: host.InjectionOutcome.UNAVAILABLE),
        push_send=runtime.push_sender(settings), scan_limit=limit)
    if getattr(args, "json", False):
        return result
    if result.get("status") == "not_live" and result.get("digest"):
        sys.stdout.write(str(result["digest"]) + "\n")
    return None


_CLI: Dict[str, Callable[[Any], Any]] = {
    "status": lambda args: runtime.status(),
    "scan": _cli_scan,
    "items": lambda args: {"items": items.recent_items(
        limit=int(getattr(args, "limit", 20) or 20), status=str(getattr(args, "status", "open") or "open"))},
    "home": _cli_home,
    "digest": lambda args: engine.compose(runtime.settings()),
    "nudge-now": lambda args: engine.nudge(runtime.settings(), inject=runtime.injector()),
    "done": lambda args: items.close_item(int(getattr(args, "item_id", 0))),
    "tick": _cli_tick,
    "funnel": lambda args: ledger.funnel(hours=int(getattr(args, "hours", 24) or 24)),
    "feedback": lambda args: {"feedback": ledger.feedback_list(limit=int(getattr(args, "limit", 50) or 50))},
}


def handle_cli(args) -> None:
    command = getattr(args, "pulselite_command", None) or "status"
    payload = _CLI.get(command, _CLI["status"])(args)
    if payload is not None:
        sys.stdout.write(_dump(payload) + "\n")

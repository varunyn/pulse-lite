"""User-facing entry points: the `/pulselite` slash command, the
`hermes pulse-lite` CLI, and the `pulselite_*` tool handlers."""
from __future__ import annotations

import dataclasses
import json
import sys
from typing import Any, Callable, Dict, Optional

from . import engine, host, ledger, planner, runtime, scan_queue, threads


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
    result = host.set_home(key)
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


_THREAD_HINT = "see /pulselite threads"


def _cmd_threads() -> str:
    found = threads.listing("active", limit=15)
    if not found:
        return "Pulse-lite: no active threads yet."
    lines = []
    for t in found:
        nxt = t["planned"][0] if t["planned"] else None
        upcoming = f" — next: {nxt['kind']} from {nxt['not_before']}" if nxt else ""
        steps = t["steps"]
        progress = f" [{sum(s['done'] for s in steps)}/{len(steps)} steps]" if steps else ""
        lines.append(f"#{t['id']} {t['title'] or t['situation'][:120]}{progress}{upcoming}")
    return "Pulse-lite threads:\n" + "\n".join(lines)


def _thread_action(raw_id: str, usage: str, run: Callable[[int], Dict[str, Any]],
                   done: Callable[[int, Dict[str, Any]], str]) -> str:
    thread_id = _parse_id(raw_id)
    if thread_id is None:
        return f"pulse-lite: give a thread id, e.g. {usage} ({_THREAD_HINT})."
    result = run(thread_id)
    if result.get("status") == "ok":
        return done(thread_id, result)
    return f"pulse-lite: thread {thread_id} not found or already closed ({_THREAD_HINT})."


def _cmd_close(raw_id: str, *, declined: bool) -> str:
    return _thread_action(
        raw_id, "/pulselite stop 3" if declined else "/pulselite done 3",
        lambda tid: threads.close(tid, declined=declined),
        lambda tid, _: (f"Pulse-lite: got it, nothing more about thread {tid}." if declined
                        else f"Pulse-lite: thread {tid} closed as done."))


def _cmd_snooze(raw_id: str, raw_days: str) -> str:
    days = int(raw_days) if raw_days.isdigit() else 3
    return _thread_action(raw_id, "/pulselite snooze 3 5", lambda tid: threads.snooze(tid, days),
                          lambda tid, r: f"Pulse-lite: thread {tid} snoozed for {r['days']}d.")


def _cmd_vote(vote: str, raw_id: str) -> str:
    return _thread_action(raw_id, f"/pulselite {vote} 3", lambda tid: threads.vote(tid, vote),
                          lambda tid, _: f"Pulse-lite: noted '{vote}' for thread {tid}.")


def _cmd_status() -> str:
    info = runtime.status()
    home = "set" if info.get("home") else "not set (run /pulselite home here)"
    warnings = []
    if not info.get("injection_allowed"):
        warnings.append("gateway injection NOT allowed for this profile "
                        "(set plugins.entries.pulse-lite.allow_gateway_injection: true)")
    if info.get("push_configured") is False:
        warnings.append("mobile push NOT configured for this profile (pair the Hermes app)")
    suffix = f"\nPulse-lite warning: {'; '.join(warnings)}." if warnings else ""
    responses = info.get("responses_7d") or {}
    judged = responses.get("engaged", 0) + responses.get("ignored", 0)
    replies = f" You replied to {responses['engaged']} of {judged} this week." if judged else ""
    return (f"Pulse-lite: {info['dirty']} sessions waiting, {info['scans']} scanned, "
            f"{info['active_threads']} active threads ({info['planned_moves']} planned moves), "
            f"home {home}.{replies}{suffix}")


def slash(raw_args: str = "") -> str:
    words = (raw_args or "").strip().split()
    command, rest = (words[0], words[1:]) if words else ("", [])
    if command == "home":
        return _guarded(_cmd_home)
    if command == "digest":
        return _guarded(_cmd_digest)
    if command in ("nudge-now", "nudge"):
        return _guarded(_cmd_nudge)
    if command == "threads":
        return _guarded(_cmd_threads)
    if command in ("done", "stop") and rest:
        return _guarded(lambda: _cmd_close(rest[0], declined=command == "stop"))
    if command == "snooze" and rest:
        return _guarded(lambda: _cmd_snooze(rest[0], rest[1] if len(rest) > 1 else ""))
    if command in threads.VOTES and rest:
        return _guarded(lambda: _cmd_vote(command, rest[0]))
    return _guarded(_cmd_status)


# ── CLI ───────────────────────────────────────────────────────────────────────

def setup_cli(subparser) -> None:
    subs = subparser.add_subparsers(dest="pulselite_command")
    subs.add_parser("status", help="Queue, scans, threads, delivery diagnostics")
    scan_p = subs.add_parser("scan", help="Plan from one ended session (one cheap LLM call)")
    scan_p.add_argument("session_id", nargs="?", default="")
    subs.add_parser("replan", help="Re-plan threads past their review time now (one cheap LLM call)")
    threads_p = subs.add_parser("threads", help="List threads with planned and sent moves")
    threads_p.add_argument("--limit", type=int, default=30)
    threads_p.add_argument("--status", default="open", choices=["open", "all", *threads.STATUSES],
                           help="Which threads to show (default: open = active + dormant)")
    home_p = subs.add_parser("home", help="Set the home chat (run from an open chat; stores its session key)")
    home_p.add_argument("session_key", nargs="?", default="")
    subs.add_parser("digest", help="Compose the nudge text through the decision gate (sends nothing)")
    subs.add_parser("nudge-now", help="Compose and inject into the home chat now (needs a live gateway)")
    for name, help_text in (("done", "Close a thread as finished"),
                            ("stop", "Close a thread: no more messages about it")):
        subs.add_parser(name, help=help_text).add_argument("thread_id", type=int)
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
        waiting = scan_queue.dirty_list(limit=1)
        if not waiting:
            return {"status": "nothing_dirty"}
        session_id, expected_ended_at = waiting[0]["session_id"], waiting[0]["ended_at"]
    return planner.scan_session(session_id, transcript_chars=runtime.settings().transcript_chars,
                                   expected_ended_at=expected_ended_at)


def _cli_home(args) -> Any:
    session_key = (getattr(args, "session_key", "") or "").strip() or runtime.calling_session_key()
    if not session_key:
        return {"status": "no_key", "hint": "run from an open chat, or pass the session key explicitly"}
    return host.set_home(session_key)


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
    "replan": lambda args: planner.replan_due() or {"status": "nothing_due"},
    "threads": lambda args: {"threads": threads.listing(
        str(getattr(args, "status", "open") or "open"), limit=int(getattr(args, "limit", 30) or 30))},
    "home": _cli_home,
    "digest": lambda args: engine.compose(runtime.settings()),
    "nudge-now": lambda args: engine.nudge(runtime.settings(), inject=runtime.injector()),
    "done": lambda args: threads.close(int(getattr(args, "thread_id", 0))),
    "stop": lambda args: threads.close(int(getattr(args, "thread_id", 0)), declined=True),
    "tick": _cli_tick,
    "funnel": lambda args: ledger.funnel(hours=int(getattr(args, "hours", 24) or 24)),
    "feedback": lambda args: {"feedback": ledger.feedback_list(limit=int(getattr(args, "limit", 50) or 50))},
}


def handle_cli(args) -> None:
    command = getattr(args, "pulselite_command", None) or "status"
    payload = _CLI.get(command, _CLI["status"])(args)
    if payload is not None:
        sys.stdout.write(_dump(payload) + "\n")

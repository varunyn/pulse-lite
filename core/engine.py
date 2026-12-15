"""The tick and manual-nudge pipelines.

A tick (scheduled pass):

1. quiet hours → `quiet`
2. upkeep (retention, thread sweep, reply outcomes of sent moves), then scan
   up to `MAX_SCAN_PER_TICK` queued sessions and re-plan one batch of threads
   past their `review_at`. All of it happens before any delivery gate, so
   nothing ever backs up, and a re-plan sees the outcomes judged this tick.
3. pacing: daily home cap → `capped`; spontaneous window → `empty`
4. delivery precondition: no home chat → `no_home`; no injector and no Bot
   Chat fallback → `deferred` (both before spending a gate call)
5. compose a due move through the decision gate → `empty` when it holds back
6. deliver: home chat, else phone push, else the Bot Chat handoff
   (`not_live` + `digest`), else `deferred`.

Every result carries `status` (the `pulselite_tick` contract: delivered |
pushed | not_live | empty | quiet | capped | no_home | deferred | error, plus
`no_injector` for dry runs), and exactly one ledger row is recorded per pass.
"""
from __future__ import annotations

import logging
import time
from typing import Any, Callable, Dict, List, Optional

from . import clock, gate, host, ledger, pacing, paths, planner, scan_queue, store, threads
from .config import Settings
from .host import InjectionOutcome

logger = logging.getLogger(__name__)

MAX_SCAN_PER_TICK = 3
NO_HOME_DETAIL = "run /pulselite home in the chat first"

Result = Dict[str, Any]


class StoreFailure(Exception):
    """A pulse-lite.db write the pass cannot continue without."""


def _write(op: Callable[[Any], Any]) -> Any:
    try:
        with store.transaction() as conn:
            return op(conn)
    except Exception as exc:  # noqa: BLE001 - surfaced as status=error
        raise StoreFailure(str(exc)) from exc


# ── composing ─────────────────────────────────────────────────────────────────

def compose(settings: Settings, *, now_dt=None) -> Result:
    """Gate one message from the due moves.

    Returns status ok (`text`, `move_id`, `thread_id`, `count`) or
    gated_silent / empty with a `detail`; always the candidate metadata.
    """
    now_dt = now_dt or clock.now()
    try:
        with store.opened() as conn:
            result = gate.choose_and_compose(
                conn, paths.home(), now_dt,
                min_score=settings.min_score,
                serendipity_enabled=settings.serendipity_enabled,
                memory_source=settings.memory_source,
                vault_path=settings.vault_path,
                vault_include_paths=settings.vault_scope,
                jev_enabled=settings.jev_gate_enabled,
            )
    except Exception as exc:  # noqa: BLE001
        result = {"status": "gate_error", "detail": str(exc)[:200]}
    status = result.get("status")
    digest: Result = {
        "status": status if status in ("ok", "gated_silent", "empty") else "empty",
        "text": (result.get("text") or "") if status == "ok" else "",
        "score": result.get("score"),
        "reason": result.get("reason") or "",
        "candidate_count": result.get("candidate_count") or 0,
        "candidate": result.get("candidate") or "",
        "why_now": result.get("why_now") or "",
    }
    if status == "ok":
        digest["move_id"] = result["move_id"]
        digest["thread_id"] = result["thread_id"]
        digest["count"] = 1
    else:
        digest["detail"] = result.get("detail") or (
            "nothing worth interrupting for" if status in ("gated_silent", "empty")
            else "decision gate unavailable")
    return digest


def _meta(digest: Result) -> Result:
    """What the ledger and callers learn about a composed nudge."""
    return {
        "move_id": digest.get("move_id"),
        "thread_id": digest.get("thread_id"),
        "score": digest.get("score"),
        "reason": digest.get("reason") or "",
        "candidate_count": digest.get("candidate_count") or 0,
        "message": digest.get("text") or "",
        "candidate": digest.get("candidate") or "",
        "why_now": digest.get("why_now") or "",
    }


def _held_back(digest: Result) -> Result:
    return {"status": "empty",
            "detail": digest.get("detail") or "nothing worth interrupting for",
            **_meta(digest)}


# ── delivery ──────────────────────────────────────────────────────────────────

def _record_sent(digest: Result, *, home: str = "", push_back_window_at=None) -> None:
    """Bookkeeping after a send; *home* is the home chat's session key when the
    message landed there (so the user's reply can be judged). The message
    already went out, so a failure here is logged and never changes the outcome."""
    def op(conn):
        threads.mark_sent(conn, digest["move_id"], now=time.time(), session_key=home)
        if push_back_window_at is not None:
            pacing.push_back_window(conn, push_back_window_at)
    try:
        _write(op)
    except StoreFailure:
        logger.exception("pulse-lite: recording a sent nudge failed")


def _try_push(push_send: host.PushSender, text: str) -> bool:
    try:
        return bool(push_send(text))
    except Exception:  # noqa: BLE001 - a failed push falls through to the next channel
        logger.exception("pulse-lite: push fallback send failed")
        return False


def _deliver(settings: Settings, digest: Result, now_dt, home: str, inject: host.Injector,
             push_send: Optional[host.PushSender]) -> Result:
    """Home chat (session key *home*) first; when it is not live, phone push,
    then the Bot Chat handoff. Each channel reserves its daily slot before sending."""
    day = clock.day_key(now_dt)
    cap = settings.max_nudges_per_day
    window = now_dt if settings.spontaneous_jitter else None
    meta = _meta(digest)
    text = digest["text"]

    if not _write(lambda conn: pacing.reserve(conn, day, cap)):
        return {"status": "capped", "detail": f"daily home cap reached ({day})", **meta}
    try:
        outcome = inject(text)
    except Exception as exc:  # noqa: BLE001 - outcome unknown: keep the slot spent
        logger.exception("pulse-lite: tick inject failed")
        return {"status": "error", "detail": str(exc)[:200], **meta}
    if outcome is InjectionOutcome.UNVERIFIED:
        # It may still land: keep the slot and never send a second copy.
        return {"status": "deferred", "detail": host.INJECTION_UNVERIFIED_DETAIL,
                "channel": ledger.UNVERIFIED, **meta}
    if outcome:
        _record_sent(digest, home=home, push_back_window_at=window)
        return {"status": "delivered", "count": digest["count"], "channel": ledger.HOME, **meta}
    _write(lambda conn: pacing.release(conn, day))

    fb_key = pacing.fallback_key(day)
    if push_send is not None:
        if not _write(lambda conn: pacing.reserve(conn, fb_key, cap)):
            return {"status": "capped", "detail": f"daily fallback cap reached ({day})", **meta}
        if _try_push(push_send, text):
            _record_sent(digest, push_back_window_at=window)
            return {"status": "pushed", "count": digest["count"], "channel": ledger.PUSH, **meta}
        _write(lambda conn: pacing.release(conn, fb_key))

    denied = outcome is InjectionOutcome.PERMISSION_DENIED
    diagnostic = {"injection_allowed": False} if denied else {}
    if not settings.allow_bot_chat_fallback:
        return {"status": "deferred",
                "detail": host.INJECTION_PERMISSION_DETAIL if denied else "home injection unavailable",
                **meta, **diagnostic}
    if not _write(lambda conn: pacing.reserve(conn, fb_key, cap)):
        return {"status": "capped", "detail": f"daily fallback cap reached ({day})", **meta}
    _record_sent(digest, push_back_window_at=window)
    return {
        "status": "not_live",
        "detail": (f"{host.INJECTION_PERMISSION_DETAIL} Deliver the digest on the fallback channel."
                   if denied else "home chat has no live session; deliver the digest on the fallback channel"),
        "digest": text, "channel": ledger.FALLBACK, **meta, **diagnostic,
    }


# ── tick ──────────────────────────────────────────────────────────────────────

def scan_queued(limit: int, transcript_chars: int) -> List[Result]:
    scanned: List[Result] = []
    for row in scan_queue.dirty_list(limit=max(1, min(limit, MAX_SCAN_PER_TICK))):
        try:
            scanned.append(planner.scan_session(
                str(row["session_id"]), transcript_chars=transcript_chars,
                expected_ended_at=row["ended_at"]))
        except Exception as exc:  # noqa: BLE001
            logger.exception("pulse-lite: tick scan failed")
            scanned.append({"status": "error", "session_id": row["session_id"],
                            "error": str(exc)[:200]})
    return scanned


def _pacing_hold(settings: Settings, now_dt) -> Optional[Result]:
    """capped / waiting-for-window, or None when a send may go out now."""
    day = clock.day_key(now_dt)
    cap = settings.max_nudges_per_day

    def op(conn):
        if pacing.sent_today(conn, day) >= cap:
            return {"status": "capped", "detail": f"already nudged {cap}x today ({day})"}
        if settings.spontaneous_jitter:
            target = pacing.send_window(conn, now_dt, max_nudges=cap)
            if now_dt.timestamp() < target:
                return {"status": "empty",
                        "detail": f"waiting for spontaneous window ({clock.clock_label(target)})"}
        return None
    return _write(op)


def _tick(settings: Settings, inject: Optional[host.Injector],
          push_send: Optional[host.PushSender], scan_limit: int) -> Result:
    now_dt = clock.now()
    if clock.in_quiet_hours(now_dt):
        return {"status": "quiet", "detail": f"quiet hours ({clock.QUIET_HOURS_LABEL})"}
    try:
        _write(lambda conn: _upkeep(conn, now_dt.timestamp()))
    except StoreFailure:
        logger.exception("pulse-lite: upkeep failed")
    scanned = scan_queued(scan_limit, settings.transcript_chars)
    replanned = replan_due()
    planning = {"scanned": scanned, "replanned": replanned}
    try:
        return {**_tick_delivery(settings, now_dt, inject, push_send), **planning}
    except StoreFailure as exc:
        return {"status": "error", "detail": f"store: {exc}"[:200], **planning}


def _upkeep(conn, now: float) -> None:
    """Retention, the thread sweep, and judging replies to sent moves."""
    # One `now` per pass (clock.now()): pruning/judging must agree with the
    # pacing clock, not the process wall clock.
    pacing.prune(conn, now)
    threads.sweep(conn, now)
    threads.resolve_outcomes(conn, now)


def replan_due() -> Optional[Result]:
    """One batched re-plan of threads past their review time (None when none)."""
    try:
        return planner.replan_due()
    except Exception as exc:  # noqa: BLE001 - planning never blocks delivery
        logger.exception("pulse-lite: re-plan failed")
        return {"status": "error", "error": str(exc)[:200]}


def _tick_delivery(settings: Settings, now_dt, inject: Optional[host.Injector],
                   push_send: Optional[host.PushSender]) -> Result:
    hold = _pacing_hold(settings, now_dt)
    if hold:
        return hold
    home = host.get_home()
    if not home:
        return {"status": "no_home", "detail": NO_HOME_DETAIL}
    if inject is None and not settings.allow_bot_chat_fallback:
        return {"status": "deferred", "detail": "home injection unavailable"}
    digest = compose(settings, now_dt=now_dt)
    if digest["status"] != "ok":
        if digest["status"] == "gated_silent" and settings.spontaneous_jitter and inject is not None:
            try:  # look again later today rather than every tick (a dry run moves nothing)
                _write(lambda conn: pacing.push_back_window(conn, now_dt))
            except StoreFailure:
                logger.exception("pulse-lite: moving the send window failed")
        return _held_back(digest)
    if inject is None:  # dry run: show what would have gone out
        return {"status": "no_injector", "digest": digest["text"], **_meta(digest)}
    return _deliver(settings, digest, now_dt, home, inject, push_send)


def tick(settings: Settings, *, inject: Optional[host.Injector] = None,
         push_send: Optional[host.PushSender] = None,
         scan_limit: int = MAX_SCAN_PER_TICK) -> Result:
    """One scheduled pass. `inject=None` is a dry run that never sends or
    counts; `push_send=None` disables the phone fallback."""
    return ledger.recorded("tick", lambda: _tick(settings, inject, push_send, scan_limit))


# ── manual nudge ──────────────────────────────────────────────────────────────

def _nudge(settings: Settings, inject: Optional[host.Injector]) -> Result:
    home = host.get_home()
    if not home:
        return {"status": "no_home", "detail": NO_HOME_DETAIL}
    if inject is None:
        return {"status": "no_ctx", "detail": "no gateway context"}
    digest = compose(settings)
    if digest["status"] != "ok":
        return _held_back(digest)
    meta = _meta(digest)
    try:
        outcome = inject(digest["text"])
    except Exception as exc:  # noqa: BLE001
        logger.exception("pulse-lite: inject failed")
        return {"status": "error", "detail": str(exc)[:200], "digest": digest["text"], **meta}
    if outcome is InjectionOutcome.UNVERIFIED:
        return {"status": "deferred", "detail": host.INJECTION_UNVERIFIED_DETAIL,
                "channel": ledger.UNVERIFIED, **meta}
    if outcome is InjectionOutcome.PERMISSION_DENIED:
        return {"status": "permission_denied", "detail": host.INJECTION_PERMISSION_DETAIL,
                "digest": digest["text"], **meta}
    if not outcome:
        return {"status": "not_live", "detail": "home chat has no live session; not delivered",
                "digest": digest["text"], **meta}
    _record_sent(digest, home=home)
    return {"status": "delivered", "count": digest["count"], "text": digest["text"],
            "channel": ledger.HOME, **meta}


def nudge(settings: Settings, *, inject: Optional[host.Injector]) -> Result:
    """Compose now and inject into the home chat only (no pacing, no
    fallback channels, no daily cap). Records one ledger row (source=nudge)."""
    return ledger.recorded("nudge", lambda: _nudge(settings, inject))

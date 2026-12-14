"""The tick ledger: one row per tick or manual nudge, plus user verdicts.

The ledger is observability only. Recording never raises into the caller,
so a broken ledger can never change what a tick does.
"""
from __future__ import annotations

import logging
import time
from typing import Any, Callable, Dict, Iterable, List, Optional

from . import clock, store, threads

logger = logging.getLogger(__name__)

CONFIRMED_VERDICTS = ("worth_it", "not_worth_it")
UNSENT_VERDICTS = ("good_silent", "should_have_spoken")
VERDICTS = CONFIRMED_VERDICTS + UNSENT_VERDICTS
SILENT_STATUSES = frozenset({"empty", "quiet", "capped", "gated_silent"})
SENT_STATUSES = ("delivered", "pushed")

# Delivery channels recorded per event. Results set `channel` explicitly; the
# 'fallback_handoff' spelling appears only in older rows.
HOME, PUSH, FALLBACK, UNVERIFIED = "home", "push", "fallback", "unverified"
_FALLBACK_CHANNELS = (FALLBACK, "fallback_handoff")


def delivery_state(status: str, channel: str = "") -> str:
    """confirmed (sent), fallback_handoff (digest handed to Bot Chat),
    unverified (accepted, landing unknown), or unsent."""
    status, channel = str(status or "").strip(), str(channel or "").strip()
    if status in SENT_STATUSES:
        return "confirmed"
    if status in ("not_live", "no_injector") and channel in _FALLBACK_CHANNELS:
        return "fallback_handoff"
    if channel == UNVERIFIED:
        return "unverified"
    return "unsent"


def eligible_verdicts(status: str, channel: str = "") -> tuple:
    """Verdicts a user may give an event: worth it or not for a confirmed
    send, good silence or should-have-spoken for an unsent one."""
    state = delivery_state(status, channel)
    if state == "confirmed":
        return CONFIRMED_VERDICTS
    return UNSENT_VERDICTS if state == "unsent" else ()


def detail_prefix(detail: str) -> str:
    """Short grouping key for a silence detail (text before '(' or ':')."""
    text = str(detail or "").strip()
    for sep in ("(", ":"):
        if sep in text:
            text = text.split(sep, 1)[0].strip()
    return text[:60] or "(none)"


# ── recording ─────────────────────────────────────────────────────────────────

def _threads_changed(entries: List[Any]) -> int:
    """Threads created or changed across planner results."""
    return sum(len(e["threads"]) for e in entries
               if isinstance(e, dict) and isinstance(e.get("threads"), list))


def _number(value: Any, cast: Callable, default: Any) -> Any:
    try:
        return cast(value) if value is not None else default
    except (TypeError, ValueError):
        return default


def record_event(result: Dict[str, Any], *, source: str = "tick") -> None:
    """Append one outcome row. Never raises."""
    try:
        if not isinstance(result, dict):
            result = {"status": "error", "detail": "non-dict result"}
        scanned = result.get("scanned") if isinstance(result.get("scanned"), list) else []
        replanned = result.get("replanned") if isinstance(result.get("replanned"), dict) else {}
        with store.transaction() as conn:
            conn.execute(
                "INSERT INTO tick_events(ts, day, source, status, detail, score,"
                " reason, scanned_count, items_found, candidate_count,"
                " channel, message, candidate, thread_id, move_id, replanned, why_now)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    time.time(), clock.day_key(clock.now()), str(source or "tick"),
                    str(result.get("status") or ""),
                    str(result.get("detail") or "")[:500],
                    _number(result.get("score"), float, None),
                    str(result.get("reason") or "")[:500],
                    len(scanned), _threads_changed(scanned),
                    _number(result.get("candidate_count") or 0, int, 0),
                    str(result.get("channel") or ""),
                    str(result.get("message") or result.get("text") or result.get("digest") or "")[:900],
                    str(result.get("candidate") or "")[:300],
                    _number(result.get("thread_id"), int, None),
                    _number(result.get("move_id"), int, None),
                    _threads_changed([replanned]),
                    str(result.get("why_now") or "")[:30],
                ),
            )
    except Exception:  # noqa: BLE001 - observability must never break a tick
        logger.warning("pulse-lite: failed to record tick event", exc_info=True)


def recorded(source: str, run: Callable[[], Dict[str, Any]]) -> Dict[str, Any]:
    """Run a pass and record exactly one ledger row for it, including an
    unexpected exception (recorded as status=error, then re-raised)."""
    try:
        result = run()
    except Exception as exc:
        record_event({"status": "error", "detail": str(exc)[:500]}, source=source)
        raise
    record_event(result, source=source)
    return result


# ── aggregation ───────────────────────────────────────────────────────────────

def new_summary() -> Dict[str, Any]:
    return {
        "total": 0,
        "by_status": {},
        "by_outcome": {},
        "confirmed_sent": 0,
        "fallback_handoffs": 0,
        "silence_by_detail": {},
        "silence_by_reason": {},
        "silence_by_cause": {},
        "scores": {"count": 0, "min": None, "max": None, "last": None, "histogram": {}},
        "candidates_total": 0,
        "threads_updated_total": 0,
        "threads_replanned_total": 0,
        "scanned_total": 0,
    }


def _bump(counter: Dict[str, int], key: str) -> None:
    counter[key] = counter.get(key, 0) + 1


def add_event(summary: Dict[str, Any], event: Dict[str, Any]) -> None:
    """Fold one event (status, channel, detail, reason, score, counts) into a summary.
    Events must be folded oldest first for `scores.last` to be the newest."""
    status = str(event.get("status") or "")
    state = delivery_state(status, event.get("channel") or "")
    summary["total"] += 1
    _bump(summary["by_status"], status)
    _bump(summary["by_outcome"], state if state in ("fallback_handoff", "unverified") else status)
    if state == "confirmed":
        summary["confirmed_sent"] += 1
    elif state == "fallback_handoff":
        summary["fallback_handoffs"] += 1
    if status in SILENT_STATUSES:
        prefix = detail_prefix(event.get("detail") or "")
        reason = str(event.get("reason") or "").strip()
        _bump(summary["silence_by_detail"], prefix)
        _bump(summary["silence_by_reason"], reason[:60] or "(none)")
        # Why it stayed quiet: the gate's own reason when it gave one, else
        # the lifecycle detail (waiting for the window, quiet hours, cap).
        _bump(summary["silence_by_cause"], reason[:80] or prefix)
    score = event.get("score")
    if score is not None:
        value = float(score)
        scores = summary["scores"]
        scores["count"] += 1
        scores["min"] = value if scores["min"] is None else min(scores["min"], value)
        scores["max"] = value if scores["max"] is None else max(scores["max"], value)
        scores["last"] = value
        _bump(scores["histogram"], str(int(value)) if value.is_integer() else str(value))
    summary["candidates_total"] += int(event.get("candidate_count") or 0)
    summary["threads_updated_total"] += int(event.get("items_found") or 0)
    summary["threads_replanned_total"] += int(event.get("replanned") or 0)
    summary["scanned_total"] += int(event.get("scanned_count") or 0)


def summarize(events: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    summary = new_summary()
    for event in events:
        add_event(summary, event)
    return summary


# `items_found` holds the threads a tick's scans created or changed (the
# column predates threads).
EVENT_COLUMNS = ("id", "ts", "day", "source", "status", "detail", "score", "reason",
                 "scanned_count", "items_found", "candidate_count", "channel",
                 "message", "candidate", "thread_id", "move_id", "replanned", "why_now")


def event_view(event: Dict[str, Any]) -> Dict[str, Any]:
    """An event row plus its derived delivery state and allowed verdicts."""
    return {
        **event,
        "delivery_state": delivery_state(event.get("status"), event.get("channel")),
        "eligible_verdicts": list(eligible_verdicts(event.get("status"), event.get("channel"))),
    }


def funnel(hours: int = 24) -> Dict[str, Any]:
    """Aggregate the last *hours* of events: why ticks were silent or sent.

    Best-effort: a store problem yields an empty-window aggregate.
    """
    window = max(1, _number(hours, int, 24))
    until = time.time()
    since = until - window * 3600
    summary = new_summary()
    out: Dict[str, Any] = {"window_hours": window, "since": since, "until": until,
                           "feedback_by_verdict": {}, "recent_events": [], "responses": None}
    try:
        with store.opened() as conn:
            rows = conn.execute(
                f"SELECT {', '.join(EVENT_COLUMNS)} FROM tick_events"
                " WHERE ts >= ? ORDER BY ts ASC, id ASC", (since,),
            ).fetchall()
            out["feedback_by_verdict"] = dict(conn.execute(
                "SELECT verdict, COUNT(*) FROM tick_feedback WHERE created_at >= ?"
                " GROUP BY verdict", (since,)).fetchall())
            out["responses"] = threads.outcome_summary(conn, since)
    except Exception:  # noqa: BLE001 - diagnostics must never break callers
        logger.warning("pulse-lite: funnel query failed", exc_info=True)
        rows = []
    events = [dict(zip(EVENT_COLUMNS, r)) for r in rows]
    for event in events:
        add_event(summary, event)
    by_status = summary["by_status"]
    out.update({
        "total_ticks": summary["total"],
        "by_status": by_status,
        "silence_by_detail": summary["silence_by_detail"],
        "silence_by_reason": summary["silence_by_reason"],
        "scores": summary["scores"],
        "delivered": by_status.get("delivered", 0),
        "pushed": by_status.get("pushed", 0),
        "not_live": by_status.get("not_live", 0),
        "confirmed_sent": summary["confirmed_sent"],
        "fallback_handoffs": summary["fallback_handoffs"],
        "candidates_total": summary["candidates_total"],
        "threads_updated_total": summary["threads_updated_total"],
        "threads_replanned_total": summary["threads_replanned_total"],
        "scanned_total": summary["scanned_total"],
        "recent_events": [event_view(e) for e in reversed(events[-20:])],
    })
    return out


# ── verdicts ──────────────────────────────────────────────────────────────────

def parse_event_id(event_id: Any) -> Optional[int]:
    if type(event_id) not in (int, str):
        return None
    try:
        value = int(event_id)
    except (TypeError, ValueError):
        return None
    return value if 0 < value < 2**63 else None


def record_feedback(event_id: Any, verdict: str, note: str = "") -> Dict[str, Any]:
    """Record the user's verdict on one event (worth it? good silence?)."""
    if verdict not in VERDICTS:
        return {"status": "bad_verdict", "verdict": verdict}
    parsed = parse_event_id(event_id)
    if parsed is None:
        return {"status": "bad_event_id"}
    try:
        with store.transaction() as conn:
            row = conn.execute("SELECT status, channel FROM tick_events WHERE id=?",
                               (parsed,)).fetchone()
            if not row:
                return {"status": "not_found", "event_id": parsed}
            eligible = eligible_verdicts(*row)
            if verdict not in eligible:
                return {"status": "ineligible_verdict", "event_id": parsed,
                        "verdict": verdict, "eligible_verdicts": list(eligible)}
            cur = conn.execute(
                "INSERT INTO tick_feedback(event_id, verdict, note, created_at) VALUES(?, ?, ?, ?)",
                (parsed, verdict, str(note or "")[:500], time.time()),
            )
    except Exception as exc:  # noqa: BLE001
        return {"status": "store_error", "error": str(exc)[:200]}
    return {"status": "ok", "id": cur.lastrowid, "event_id": parsed, "verdict": verdict}


def feedback_list(limit: int = 50) -> List[Dict[str, Any]]:
    """Recent verdicts joined with their event (eval export)."""
    try:
        with store.opened() as conn:
            rows = conn.execute(
                "SELECT f.id, f.event_id, f.verdict, f.note, f.created_at,"
                " e.ts, e.status, e.message, e.candidate, e.score, e.reason, e.channel, e.source"
                " FROM tick_feedback f LEFT JOIN tick_events e ON e.id = f.event_id"
                " ORDER BY f.id DESC LIMIT ?",
                (max(1, int(limit)),),
            ).fetchall()
    except Exception:  # noqa: BLE001 - diagnostics must never break callers
        logger.warning("pulse-lite: tick feedback list failed", exc_info=True)
        return []
    out = []
    for (fid, event_id, verdict, note, created_at, ts, status, message, candidate,
         score, reason, channel, source) in rows:
        available = ts is not None
        out.append({
            "id": fid, "event_id": event_id, "verdict": verdict, "note": note,
            "created_at": created_at, "ts": ts, "status": status, "message": message,
            "candidate": candidate, "score": score, "reason": reason,
            "channel": channel, "source": source, "event_available": available,
            "delivery_state": delivery_state(status, channel) if available else None,
        })
    return out

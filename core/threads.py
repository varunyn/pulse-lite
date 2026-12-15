"""Threads and moves: the single owner of what pulse-lite knows about the
user's ongoing situations and what it could say about them.

A thread is one ongoing situation, written and maintained by the planner.
A move is one possible message for a thread (`ask`, `offer`, `check_in`,
`remind`), sendable from the thread's text alone. The planner replaces a thread's planned moves on
every plan; a sent move is history and is never rewritten.

Plans arrive here already validated (`planner` parses model replies into
`ThreadUpdate`s), so this module only stores them and answers queries.

A move sent into the home chat is later judged by whether the user replied
there within `RESPONSE_WINDOW_HOURS` (`resolve_outcomes`); the outcomes feed
the re-plan (each sent move carries its outcome) and, summed up by kind, the
response profile that the planner and the gate both read.
"""
from __future__ import annotations

import json
import sqlite3
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from . import clock, hermes_state, store

KINDS = ("ask", "offer", "check_in", "remind")
STATUSES = ("active", "dormant", "closed")
VOTES = ("liked", "meh")

MAX_THREADS_IN_PROMPT = 40
DORMANT_AFTER_DAYS = 21
MAX_ACTIVE_THREADS = 60
DEFAULT_REVIEW_DAYS = 7
DEFAULT_MOVE_DAYS = 7
POST_SEND_REVIEW_HOURS = 12
THREAD_GAP_HOURS = 4
HISTORY_MOVES = 5
RESPONSE_WINDOW_HOURS = 12
PROFILE_MOVES = 50

_THREAD_COLUMNS = ("id", "situation", "known", "unknown", "horizon", "review_at", "status",
                   "closed_reason", "snooze_until", "created_at", "updated_at", "touched_at",
                   "last_nudged_at", "title", "steps")


@dataclass(frozen=True)
class Move:
    kind: str
    brief: str
    why: str
    not_before: float
    expires: float


@dataclass(frozen=True)
class ThreadUpdate:
    """One validated thread change. `thread_id=None` creates a thread; for
    an update, only the fields present in `fields` change. `moves=None`
    keeps the planned moves; a list (possibly empty) replaces them."""
    thread_id: Optional[int]
    fields: Dict[str, Any] = field(default_factory=dict)
    moves: Optional[Tuple[Move, ...]] = None
    evidence: str = ""


# ── horizon ───────────────────────────────────────────────────────────────────

def valid_horizon(value: Any) -> Optional[str]:
    """The normalized horizon (`none`, `ongoing`, a date, or `date..date`), else None."""
    if not isinstance(value, str):
        return None
    raw = value.strip().lower()
    if raw in ("none", "ongoing"):
        return raw
    parts = raw.split("..")
    if len(parts) > 2 or not all(len(p) == 10 and clock.parse_local(p) is not None for p in parts):
        return None
    if len(parts) == 2 and parts[1] < parts[0]:
        return None
    return raw


def horizon_end(horizon: str) -> Optional[float]:
    """The exclusive end of a dated horizon, None for `none` / `ongoing`."""
    if horizon in ("none", "ongoing"):
        return None
    return clock.parse_local(horizon.split("..")[-1], end_of_day=True)


# ── reading ───────────────────────────────────────────────────────────────────

def _thread(row: Tuple[Any, ...]) -> Dict[str, Any]:
    thread = dict(zip(_THREAD_COLUMNS, row))
    thread["known"] = json.loads(thread["known"] or "[]")
    thread["unknown"] = json.loads(thread["unknown"] or "[]")
    thread["steps"] = json.loads(thread["steps"] or "[]")
    return thread


def _date(ts: Optional[float]) -> Optional[str]:
    return clock.day_key(clock.from_ts(ts)) if ts else None


def _moves(conn: sqlite3.Connection, thread_id: int, state: str, limit: int = 3) -> List[Dict[str, Any]]:
    order = "sent_at DESC" if state == "sent" else "not_before"
    rows = conn.execute(
        f"SELECT id, kind, brief, why, not_before, expires, sent_at, outcome"
        f" FROM moves WHERE thread_id=? AND state=? ORDER BY {order} LIMIT ?",
        (thread_id, state, limit),
    ).fetchall()
    return [{"id": mid, "kind": kind, "brief": brief, "why": why,
             "not_before": _date(nb), "expires": _date(exp),
             **({"sent": _date(sent), "outcome": outcome} if state == "sent" else {})}
            for mid, kind, brief, why, nb, exp, sent, outcome in rows]


def get(conn: sqlite3.Connection, thread_id: int) -> Optional[Dict[str, Any]]:
    row = conn.execute(f"SELECT {', '.join(_THREAD_COLUMNS)} FROM threads WHERE id=?",
                       (thread_id,)).fetchone()
    return _thread(row) if row else None


def index(conn: sqlite3.Connection, limit: int = MAX_THREADS_IN_PROMPT) -> List[Dict[str, Any]]:
    """Open threads for the planner prompt: active first, then dormant, each
    most recently discussed first."""
    rows = conn.execute(
        f"SELECT {', '.join(_THREAD_COLUMNS)} FROM threads WHERE status != 'closed'"
        " ORDER BY status = 'active' DESC, touched_at DESC LIMIT ?", (limit,),
    ).fetchall()
    out = []
    for row in rows:
        thread = _thread(row)
        out.append({
            "id": thread["id"], "status": thread["status"], "title": thread["title"],
            "situation": thread["situation"], "known": thread["known"],
            "unknown": thread["unknown"], "steps": thread["steps"], "horizon": thread["horizon"],
            "planned": [{"kind": m["kind"], "brief": m["brief"]}
                        for m in _moves(conn, thread["id"], "planned")],
        })
    return out


def due_for_review(conn: sqlite3.Connection, now: float, limit: int) -> List[Dict[str, Any]]:
    """Active threads whose `review_at` has passed, with their move history."""
    rows = conn.execute(
        f"SELECT {', '.join(_THREAD_COLUMNS)} FROM threads"
        " WHERE status='active' AND review_at <= ? ORDER BY review_at LIMIT ?", (now, limit),
    ).fetchall()
    out = []
    for row in rows:
        thread = _thread(row)
        out.append({
            "id": thread["id"], "title": thread["title"], "situation": thread["situation"],
            "known": thread["known"], "unknown": thread["unknown"], "steps": thread["steps"],
            "horizon": thread["horizon"],
            "last_discussed": _date(thread["touched_at"]),
            "planned": _moves(conn, thread["id"], "planned"),
            "sent": _moves(conn, thread["id"], "sent", HISTORY_MOVES),
        })
    return out


def due_moves(conn: sqlite3.Connection, now: float) -> List[Dict[str, Any]]:
    """Planned moves inside their window on active, unsnoozed threads, one
    per thread (the soonest to expire). A thread rests `THREAD_GAP_HOURS`
    after a message, except for a `remind` move that became due after it.
    When to touch a thread again is the planner's call (`not_before`,
    re-planned with the send history after every send)."""
    rows = conn.execute(
        "SELECT m.id, m.kind, m.brief, m.why, m.expires,"
        " t.id, t.situation, t.known, t.unknown, t.horizon, t.last_nudged_at"
        " FROM moves m JOIN threads t ON t.id = m.thread_id"
        " WHERE m.state='planned' AND m.not_before <= ? AND m.expires > ?"
        " AND t.status='active' AND t.snooze_until <= ?"
        " AND (t.last_nudged_at IS NULL OR t.last_nudged_at <= ?"
        "      OR (m.kind='remind' AND m.not_before > t.last_nudged_at))"
        " ORDER BY m.expires, m.id",
        (now, now, now, now - THREAD_GAP_HOURS * 3600),
    ).fetchall()
    out: List[Dict[str, Any]] = []
    taken: set = set()
    for (move_id, kind, brief, why, expires, thread_id, situation, known, unknown,
         horizon, last_nudged) in rows:
        if thread_id in taken:
            continue
        taken.add(thread_id)
        out.append({
            "move_id": move_id, "thread_id": thread_id, "kind": kind, "brief": brief,
            "why": why, "expires": _date(expires),
            "situation": situation, "known": json.loads(known or "[]"),
            "unknown": json.loads(unknown or "[]"), "horizon": horizon,
            "last_nudged": _date(last_nudged),
        })
    return out


def listing(status: str = "open", limit: int = 30) -> List[Dict[str, Any]]:
    """Threads for the CLI and dashboard: `open` (active + dormant), a single
    status, or `all`; each with its planned and recently sent moves."""
    where = {"open": "WHERE status != 'closed'", "all": ""}.get(
        status, "WHERE status = ?" if status in STATUSES else "WHERE status != 'closed'")
    params: Tuple[Any, ...] = (status,) if status in STATUSES else ()
    with store.opened() as conn:
        rows = conn.execute(
            f"SELECT {', '.join(_THREAD_COLUMNS)} FROM threads {where}"
            " ORDER BY status = 'active' DESC, touched_at DESC LIMIT ?", (*params, max(1, limit)),
        ).fetchall()
        out = []
        for row in rows:
            thread = _thread(row)
            thread["planned"] = _moves(conn, thread["id"], "planned")
            thread["sent"] = _moves(conn, thread["id"], "sent", HISTORY_MOVES)
            out.append(thread)
    return out


def counts(conn: sqlite3.Connection) -> Dict[str, int]:
    by_status = dict(conn.execute("SELECT status, COUNT(*) FROM threads GROUP BY status").fetchall())
    planned = conn.execute("SELECT COUNT(*) FROM moves WHERE state='planned'").fetchone()[0]
    return {"active_threads": by_status.get("active", 0),
            "dormant_threads": by_status.get("dormant", 0), "planned_moves": planned}


def feedback_summary(conn: sqlite3.Connection) -> str:
    """The latest thread votes as `vote(situation…)` for the gate."""
    rows = conn.execute(
        "SELECT f.vote, t.situation, f.topic FROM feedback f LEFT JOIN threads t ON t.id = f.thread_id"
        " ORDER BY f.id DESC LIMIT 15").fetchall()
    if not rows:
        return "none yet"
    return "; ".join(f"{vote}({(situation or topic or 'general')[:80]})" for vote, situation, topic in rows)


# ── writing (inside the caller's transaction) ─────────────────────────────────

def _insert_moves(conn: sqlite3.Connection, thread_id: int, moves: Tuple[Move, ...], now: float) -> None:
    conn.execute("UPDATE moves SET state='superseded' WHERE thread_id=? AND state='planned'", (thread_id,))
    conn.executemany(
        "INSERT INTO moves(thread_id, kind, brief, why, not_before, expires, created_at)"
        " VALUES(?, ?, ?, ?, ?, ?, ?)",
        [(thread_id, m.kind, m.brief, m.why, m.not_before, m.expires, now)
         for m in moves],
    )


_JSON_FIELDS = ("known", "unknown", "steps")
_UPDATABLE = ("title", "situation", "known", "unknown", "steps", "horizon", "review_at", "status",
              "closed_reason")


def _keep_ticks(conn: sqlite3.Connection, thread_id: int,
                steps: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """*steps* with every step that is already done kept done: only the user
    unticks a step (`set_step`), a plan never does."""
    row = conn.execute("SELECT steps FROM threads WHERE id=?", (thread_id,)).fetchone()
    done = {s["text"] for s in json.loads(row[0] or "[]") if s["done"]} if row else set()
    return [{"text": s["text"], "done": s["done"] or s["text"] in done} for s in steps]


def apply(conn: sqlite3.Connection, updates: List[ThreadUpdate], *, now: float,
          session_id: str = "") -> List[int]:
    """Store validated updates; returns the ids of threads created or changed.

    With *session_id* (a chat scan) every touched thread counts as discussed
    now and records its evidence. Closing a thread supersedes its planned
    moves. An update naming a thread that no longer exists is skipped.
    """
    changed: List[int] = []
    for update in updates:
        values = {k: (json.dumps(v, ensure_ascii=False) if k in _JSON_FIELDS else v)
                  for k, v in update.fields.items() if k in _UPDATABLE}
        if update.thread_id is None:
            values.setdefault("review_at", now + DEFAULT_REVIEW_DAYS * 86400)
            columns = ["created_at", "updated_at", "touched_at", *values]
            thread_id = conn.execute(
                f"INSERT INTO threads({', '.join(columns)}) VALUES({', '.join('?' * len(columns))})",
                (now, now, now, *values.values()),
            ).lastrowid
        else:
            thread_id = update.thread_id
            if "steps" in update.fields:
                values["steps"] = json.dumps(_keep_ticks(conn, thread_id, update.fields["steps"]),
                                             ensure_ascii=False)
            values["updated_at"] = now
            if session_id:  # discussed again: a dormant thread wakes up
                values["touched_at"] = now
                values.setdefault("status", "active")
            assignments = ", ".join(f"{k}=?" for k in values)
            # A closed thread is final (the user or planner ended it, possibly
            # while this plan was being made); new chat starts a new thread.
            if not conn.execute(f"UPDATE threads SET {assignments} WHERE id=? AND status != 'closed'",
                                (*values.values(), thread_id)).rowcount:
                continue
        if session_id and update.evidence:
            conn.execute(
                "INSERT OR REPLACE INTO thread_sessions(thread_id, session_id, evidence) VALUES(?, ?, ?)",
                (thread_id, session_id, update.evidence),
            )
        if update.fields.get("status") == "closed":
            _insert_moves(conn, thread_id, (), now)
        elif update.moves is not None:
            _insert_moves(conn, thread_id, update.moves, now)
        changed.append(thread_id)
    return changed


def postpone_review(conn: sqlite3.Connection, thread_ids: List[int], until: float) -> None:
    conn.executemany("UPDATE threads SET review_at=? WHERE id=?", [(until, t) for t in thread_ids])


def mark_sent(conn: sqlite3.Connection, move_id: int, *, now: float, session_key: str = "") -> None:
    """Record a sent move (the thread rests for the rest of the day). The thread is
    reviewed again soon, so the planner reconsiders what comes next.

    *session_key* is the home chat a delivered move landed in, where the
    user's reply is looked for; a move sent elsewhere (push, Bot Chat) passes
    none and is never judged."""
    row = conn.execute("UPDATE moves SET state='sent', sent_at=?, session_key=?"
                       " WHERE id=? AND state='planned' RETURNING thread_id",
                       (now, session_key, move_id)).fetchone()
    if row:
        conn.execute("UPDATE threads SET last_nudged_at=?, review_at=min(review_at, ?) WHERE id=?",
                     (now, now + POST_SEND_REVIEW_HOURS * 3600, row[0]))


def resolve_outcomes(conn: sqlite3.Connection, now: float) -> int:
    """Judge home-chat moves still awaiting a reply; returns how many were decided.

    A genuine user turn in the home chat within the window makes the move
    `engaged` as soon as it exists; a window that closed without one makes it
    `ignored`, but only when Hermes' store was readable (otherwise the move
    waits for a later tick rather than being judged blind).
    """
    window = RESPONSE_WINDOW_HOURS * 3600
    decided = 0
    for move_id, sent_at, session_key in conn.execute(
            "SELECT id, sent_at, session_key FROM moves"
            " WHERE state='sent' AND outcome='' AND session_key != '' ORDER BY sent_at").fetchall():
        replied_at, readable = hermes_state.first_reply(session_key, after=sent_at,
                                                        until=sent_at + window)
        if replied_at is not None:
            conn.execute("UPDATE moves SET outcome='engaged', replied_at=? WHERE id=?",
                         (replied_at, move_id))
        elif readable and now >= sent_at + window:
            conn.execute("UPDATE moves SET outcome='ignored' WHERE id=?", (move_id,))
        else:
            continue
        decided += 1
    return decided


def response_profile(conn: sqlite3.Connection) -> str:
    """How the user has answered recent moves, by kind, e.g.
    'ask: replied 4 of 6; check_in: replied 0 of 2' ('none yet' before any)."""
    counts: Dict[str, List[int]] = {}
    for kind, outcome in conn.execute(
            "SELECT kind, outcome FROM moves WHERE outcome != '' ORDER BY sent_at DESC LIMIT ?",
            (PROFILE_MOVES,)):
        tally = counts.setdefault(kind, [0, 0])
        tally[0] += outcome == "engaged"
        tally[1] += 1
    if not counts:
        return "none yet"
    return "; ".join(f"{kind}: replied {engaged} of {total}"
                     for kind, (engaged, total) in sorted(counts.items()))


def outcome_summary(conn: sqlite3.Connection, since: float) -> Dict[str, Any]:
    """Replies to home-chat moves sent since *since*: totals, the reply rate
    over judged moves (None before any), and splits by move kind and by the
    gate's `why_now` for the send."""
    out: Dict[str, Any] = {"window_hours": RESPONSE_WINDOW_HOURS, "engaged": 0, "ignored": 0,
                           "pending": 0, "rate": None, "by_kind": {}, "by_why_now": {}}
    for kind, outcome, why_now in conn.execute(
            "SELECT m.kind, m.outcome, COALESCE(MAX(e.why_now), '') FROM moves m"
            " LEFT JOIN tick_events e ON e.move_id = m.id AND e.status = 'delivered'"
            " WHERE m.state='sent' AND m.session_key != '' AND m.sent_at >= ?"
            " GROUP BY m.id", (since,)):
        key = outcome if outcome in ("engaged", "ignored") else "pending"
        out[key] += 1
        for split, value in (("by_kind", kind), ("by_why_now", why_now or "(unknown)")):
            bucket = out[split].setdefault(value, {"engaged": 0, "ignored": 0, "pending": 0})
            bucket[key] += 1
    judged = out["engaged"] + out["ignored"]
    if judged:
        out["rate"] = round(out["engaged"] / judged, 3)
    return out


def sweep(conn: sqlite3.Connection, now: float) -> None:
    """Expire lapsed moves; rest threads nobody has discussed for
    `DORMANT_AFTER_DAYS` (unless their horizon is still ahead) and the
    least recently discussed beyond `MAX_ACTIVE_THREADS`."""
    conn.execute("UPDATE moves SET state='expired' WHERE state='planned' AND expires <= ?", (now,))
    stale = conn.execute("SELECT id, horizon FROM threads WHERE status='active' AND touched_at < ?",
                         (now - DORMANT_AFTER_DAYS * 86400,)).fetchall()
    resting = [tid for tid, horizon in stale if (horizon_end(horizon) or 0) <= now]
    resting += [tid for (tid,) in conn.execute(
        "SELECT id FROM threads WHERE status='active' ORDER BY touched_at DESC LIMIT -1 OFFSET ?",
        (MAX_ACTIVE_THREADS,)).fetchall()]
    for tid in set(resting):
        conn.execute("UPDATE threads SET status='dormant' WHERE id=?", (tid,))
        _insert_moves(conn, tid, (), now)


# ── user actions ──────────────────────────────────────────────────────────────

def forget_sessions(conn: sqlite3.Connection, session_ids: List[str]) -> List[int]:
    """Forget what came from chats the user deleted: their evidence rows go,
    and a thread left with no source chat goes with its moves and votes.
    Returns the ids of the threads removed."""
    if not session_ids:
        return []
    marks = ",".join("?" * len(session_ids))
    touched = [r[0] for r in conn.execute(
        f"SELECT DISTINCT thread_id FROM thread_sessions WHERE session_id IN ({marks})", session_ids)]
    conn.execute(f"DELETE FROM thread_sessions WHERE session_id IN ({marks})", session_ids)
    orphaned = [t for t in touched if not conn.execute(
        "SELECT 1 FROM thread_sessions WHERE thread_id=? LIMIT 1", (t,)).fetchone()]
    for table, column in (("moves", "thread_id"), ("feedback", "thread_id"), ("threads", "id")):
        conn.executemany(f"DELETE FROM {table} WHERE {column}=?", [(t,) for t in orphaned])
    return orphaned


def _record_vote(conn: sqlite3.Connection, thread_id: int, vote: str) -> None:
    conn.execute("INSERT INTO feedback(thread_id, vote, created_at) VALUES(?, ?, ?)",
                 (thread_id, vote, time.time()))


def _act(thread_id: Any, vote: Optional[str], op) -> Dict[str, Any]:
    """Run *op* on an open thread and record *vote* (None records none).
    *op* may return a failure result instead, which then leaves no trace."""
    if type(thread_id) is not int or not 0 < thread_id < 2**63:
        return {"status": "bad_thread_id"}
    try:
        with store.transaction() as conn:
            if not conn.execute("SELECT 1 FROM threads WHERE id=? AND status != 'closed'",
                                (thread_id,)).fetchone():
                return {"status": "not_found", "id": thread_id}
            failed = op(conn)
            if failed:
                return failed
            if vote:
                _record_vote(conn, thread_id, vote)
    except Exception as exc:  # noqa: BLE001
        return {"status": "store_error", "error": str(exc)[:200]}
    return {"status": "ok", "id": thread_id}


def close(thread_id: Any, *, declined: bool = False) -> Dict[str, Any]:
    """Close a thread: finished (`done`) or the user wants no more about it (`stop`)."""
    reason, vote = ("user asked to stop", "stop") if declined else ("user marked done", "done")
    now = time.time()

    def op(conn):
        conn.execute("UPDATE threads SET status='closed', closed_reason=?, updated_at=? WHERE id=?",
                     (reason, now, thread_id))
        _insert_moves(conn, thread_id, (), now)
    return _act(thread_id, vote, op)


def snooze(thread_id: Any, days: int = 3) -> Dict[str, Any]:
    until = time.time() + max(1, int(days)) * 86400

    def op(conn):
        conn.execute("UPDATE threads SET snooze_until=? WHERE id=?", (until, thread_id))
    result = _act(thread_id, "snooze", op)
    return {**result, "days": max(1, int(days))} if result["status"] == "ok" else result


def vote(thread_id: Any, choice: str) -> Dict[str, Any]:
    if choice not in VOTES:
        return {"status": "bad_vote"}
    return {**_act(thread_id, choice, lambda conn: None), "vote": choice}


def set_step(thread_id: Any, text: Any, done: bool) -> Dict[str, Any]:
    """Tick (or untick) the step whose text is *text*. A step the plan has
    since reworded or dropped is `not_found`, so a stale page changes nothing."""
    def op(conn):
        steps = json.loads(conn.execute("SELECT steps FROM threads WHERE id=?",
                                        (thread_id,)).fetchone()[0] or "[]")
        if not any(s["text"] == text for s in steps):
            return {"status": "not_found", "id": thread_id, "step": text}
        conn.execute("UPDATE threads SET steps=? WHERE id=?", (json.dumps(
            [{**s, "done": bool(done)} if s["text"] == text else s for s in steps],
            ensure_ascii=False), thread_id))
        return None
    return {**_act(thread_id, None, op), "step": text, "done": bool(done)}

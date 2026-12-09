"""Tracked state: the dirty-session queue, follow-up items, feedback, home chat."""
from __future__ import annotations

import logging
import sqlite3
import time
from typing import Any, Dict, Iterable, Iterator, List, Optional

from . import hermes_state, store

logger = logging.getLogger(__name__)

ACTIVE_STATUSES = ("open", "delivered")
ITEM_STATUSES = ("open", "delivered", "done", "cancelled")
CLOSED_STATUSES = ("done", "cancelled")
VOTES = ("liked", "meh")
MAX_ROW_ID = 2**63
RETRY_BASE_SECONDS = 30 * 60
RETRY_MAX_SECONDS = 12 * 3600

_ITEM_COLUMNS = ("id", "kind", "topic", "text", "evidence", "due", "explicit",
                 "session_id", "created_at", "status", "snooze_until")


def valid_row_id(value: Any) -> bool:
    return type(value) is int and 0 < value < MAX_ROW_ID


# ── dirty-session queue ───────────────────────────────────────────────────────

def mark_dirty(session_id: str) -> None:
    """Queue an ended session for scanning. Cron sessions (including this
    plugin's own runs) carry no follow-ups and are skipped."""
    if not session_id or hermes_state.session_source(session_id) == "cron":
        return
    try:
        with store.transaction() as conn:
            conn.execute(
                "INSERT INTO dirty(session_id, ended_at) VALUES(?, ?)"
                " ON CONFLICT(session_id) DO UPDATE SET"
                " ended_at = max(excluded.ended_at, dirty.ended_at + 0.000001),"
                " attempts = 0, retry_at = 0",
                (session_id, time.time()),
            )
    except Exception:  # noqa: BLE001 - marking dirty must never break a session end
        logger.exception("pulse-lite: mark_dirty failed")


def dirty_list(limit: int = 50) -> List[Dict[str, Any]]:
    """Queued sessions due for a scan: never-failed first, then oldest first.

    A session whose scan failed waits out its backoff and then queues behind
    fresh sessions, so one that keeps failing can never starve the rest.
    """
    try:
        with store.opened() as conn:
            rows = conn.execute(
                "SELECT session_id, ended_at FROM dirty WHERE retry_at <= ?"
                " ORDER BY attempts, ended_at LIMIT ?", (time.time(), limit),
            ).fetchall()
    except Exception:  # noqa: BLE001
        return []
    return [{"session_id": r[0], "ended_at": r[1]} for r in rows]


def retry_later(session_id: str, ended_at: Optional[float]) -> None:
    """Back off a queued session after a retryable scan failure (export, model,
    reply or store). Backoff doubles per attempt from `RETRY_BASE_SECONDS` up
    to `RETRY_MAX_SECONDS`; a session that ended again meanwhile (new
    `ended_at`) is left alone. Retention drops the row after 14 days."""
    if ended_at is None:
        return
    try:
        with store.transaction() as conn:
            conn.execute(
                "UPDATE dirty SET attempts = attempts + 1,"
                " retry_at = ? + min(?, ? * (1 << min(attempts, 16)))"
                " WHERE session_id = ? AND ended_at = ?",
                (time.time(), RETRY_MAX_SECONDS, RETRY_BASE_SECONDS, session_id, ended_at),
            )
    except Exception:  # noqa: BLE001 - the row stays due; the next tick retries
        logger.exception("pulse-lite: deferring a failed scan failed")


# ── items ─────────────────────────────────────────────────────────────────────

def _item(row: Iterable[Any]) -> Dict[str, Any]:
    item = dict(zip(_ITEM_COLUMNS, row))
    item["explicit"] = bool(item["explicit"])
    return item


def recent_items(limit: int = 20, status: str = "open", offset: int = 0,
                 before_id: Optional[int] = None) -> List[Dict[str, Any]]:
    """Newest items with *status* (an item status, or 'all'; unknown means 'open').

    `before_id` pages by keyset (id < before_id) instead of OFFSET, so rows
    inserted or closed between page reads cannot shift the window.
    """
    conditions: List[str] = []
    params: List[Any] = []
    if status != "all":
        conditions.append("status=?")
        params.append(status if status in ITEM_STATUSES else "open")
    if before_id is not None:
        conditions.append("id < ?")
        params.append(before_id)
    where = (" WHERE " + " AND ".join(conditions)) if conditions else ""
    try:
        with store.opened() as conn:
            rows = conn.execute(
                f"SELECT {', '.join(_ITEM_COLUMNS)} FROM items{where}"
                " ORDER BY id DESC LIMIT ? OFFSET ?",
                (*params, limit, max(0, offset)),
            ).fetchall()
    except Exception:  # noqa: BLE001
        return []
    return [_item(r) for r in rows]


def iter_items(status: str = "open", *, batch_size: int = 64) -> Iterator[Dict[str, Any]]:
    """Every item with *status*, newest first, paged so writes cannot shift a page."""
    cursor: Optional[int] = None
    while True:
        batch = recent_items(limit=batch_size, status=status, before_id=cursor)
        yield from batch
        if len(batch) < batch_size:
            return
        cursor = batch[-1]["id"]


def mark_nudged(conn: sqlite3.Connection, item_ids: List[int], *, home: bool) -> None:
    """Stamp items as nudged. A home-chat delivery also moves open items to
    'delivered'; a fallback send only starts their topic cooldown."""
    if not item_ids:
        return
    update = (
        "UPDATE items SET status='delivered', last_nudged_at=? WHERE id=? AND status='open'"
        if home else "UPDATE items SET last_nudged_at=? WHERE id=?"
    )
    now = time.time()
    conn.executemany(update, [(now, item_id) for item_id in item_ids])


def record_feedback(conn: sqlite3.Connection, *, vote: str, item_id: Optional[int] = None,
                    topic: str = "", kind: str = "") -> None:
    """Record a vote inside the caller's transaction."""
    conn.execute(
        "INSERT INTO feedback(item_id, topic, kind, vote, created_at) VALUES(?, ?, ?, ?, ?)",
        (item_id, topic.strip().lower(), kind.strip().lower(), vote, time.time()),
    )


def _update_active_item(item_id: int, vote: str, assignment: str, value: Any) -> bool:
    """Apply `SET <assignment>=value` to an active item and record *vote*, atomically."""
    with store.transaction() as conn:
        row = conn.execute(
            "SELECT kind, topic FROM items WHERE id=? AND status IN ('open', 'delivered')",
            (item_id,),
        ).fetchone()
        if not row:
            return False
        conn.execute(f"UPDATE items SET {assignment}=? WHERE id=?", (value, item_id))
        record_feedback(conn, vote=vote, item_id=item_id,
                        topic=str(row[1] or ""), kind=str(row[0] or ""))
    return True


def close_item(item_id: int, status: str = "done") -> Dict[str, Any]:
    """Close an active item (done/cancelled) so it is never nudged again."""
    if status not in CLOSED_STATUSES:
        return {"status": "bad_status"}
    try:
        changed = _update_active_item(item_id, status, "status", status)
    except Exception as exc:  # noqa: BLE001
        return {"status": "store_error", "error": str(exc)[:200]}
    return {"status": "ok" if changed else "not_found", "id": item_id}


def snooze_item(item_id: int, days: int = 3) -> Dict[str, Any]:
    until = time.time() + max(1, days) * 86400
    try:
        changed = _update_active_item(item_id, "snooze", "snooze_until", until)
    except Exception as exc:  # noqa: BLE001
        return {"status": "store_error", "error": str(exc)[:200]}
    return {"status": "ok" if changed else "not_found", "id": item_id, "days": days}


def record_vote(vote: str, topic: str = "", item_id: Optional[int] = None) -> Dict[str, Any]:
    """A liked/meh vote on a topic, or on an active item (taking its topic)."""
    if vote not in VOTES:
        return {"status": "bad_vote"}
    if item_id is not None and not valid_row_id(item_id):
        return {"status": "bad_item_id"}
    resolved_topic, resolved_kind = str(topic or ""), ""
    try:
        with store.transaction() as conn:
            if item_id is not None:
                row = conn.execute(
                    "SELECT kind, topic FROM items WHERE id=? AND status IN ('open', 'delivered')",
                    (item_id,),
                ).fetchone()
                if not row:
                    return {"status": "not_found", "id": item_id}
                resolved_kind, resolved_topic = str(row[0] or ""), str(row[1] or "")
            record_feedback(conn, vote=vote, item_id=item_id,
                            topic=resolved_topic, kind=resolved_kind)
    except Exception as exc:  # noqa: BLE001
        return {"status": "store_error", "error": str(exc)[:200]}
    out: Dict[str, Any] = {"status": "ok", "vote": vote, "topic": resolved_topic}
    if item_id is not None:
        out["item_id"] = item_id
    return out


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


def counts() -> Dict[str, Any]:
    """Queue, item and scan counts plus the (redacted) home chat."""
    with store.opened() as conn:
        dirty = conn.execute("SELECT COUNT(*) FROM dirty").fetchone()[0]
        open_items = conn.execute("SELECT COUNT(*) FROM items WHERE status='open'").fetchone()[0]
        scans = conn.execute("SELECT COUNT(*) FROM scans").fetchone()[0]
        home_row = conn.execute("SELECT session_key, set_at FROM home LIMIT 1").fetchone()
    return {
        "dirty": dirty, "open_items": open_items, "scans": scans,
        "home": {"session_key": home_row[0][:12] + "…", "set_at": home_row[1]} if home_row else None,
    }

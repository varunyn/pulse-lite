"""The dirty-session queue: ended sessions waiting for the planner.

`mark_dirty` runs from `on_session_end`; the tick drains due rows through
`planner.scan_session`. A failed scan backs off behind fresh sessions.
"""
from __future__ import annotations

import logging
import time
from typing import Any, Dict, List, Optional

from . import store

logger = logging.getLogger(__name__)

RETRY_BASE_SECONDS = 30 * 60
RETRY_MAX_SECONDS = 12 * 3600


def mark_dirty(session_id: str) -> None:
    """Queue an ended session for scanning."""
    if not session_id:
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


def forget(conn, session_ids: List[str]) -> None:
    """Drop the queue row and scan watermark of deleted sessions."""
    for table in ("dirty", "scans"):
        conn.executemany(f"DELETE FROM {table} WHERE session_id=?", [(s,) for s in session_ids])


def counts(conn) -> Dict[str, int]:
    return {"dirty": conn.execute("SELECT COUNT(*) FROM dirty").fetchone()[0],
            "scans": conn.execute("SELECT COUNT(*) FROM scans").fetchone()[0]}

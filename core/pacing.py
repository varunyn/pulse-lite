"""Send pacing: daily caps, the spontaneous-time window, and retention.

Daily counters are keyed by local day: `YYYY-MM-DD` counts home-chat
deliveries and `YYYY-MM-DD:fb` counts fallback sends (push or Bot Chat), each
capped at `max_nudges_per_day`. A slot is reserved before a send and released
if the send is refused, so a hung or failed send can never exceed the cap.
"""
from __future__ import annotations

import random
import sqlite3
import time
from datetime import datetime

MAX_NUDGES_PER_DAY = 5
WINDOW_START = (8, 30)   # spontaneous sends happen between 08:30 ...
WINDOW_END = (20, 30)    # ... and 20:30 local time
FIRST_WINDOW_MINUTES = 120


def fallback_key(day: str) -> str:
    return day + ":fb"


def sent_today(conn: sqlite3.Connection, key: str) -> int:
    row = conn.execute("SELECT count FROM nudges WHERE day=?", (key,)).fetchone()
    return int(row[0]) if row else 0


def reserve(conn: sqlite3.Connection, key: str, cap: int) -> bool:
    """Take one slot under *cap*; False when the cap is spent."""
    if cap <= 0:
        return False
    return conn.execute(
        "INSERT INTO nudges(day, count) VALUES(?, 1)"
        " ON CONFLICT(day) DO UPDATE SET count = count + 1 WHERE count < ?",
        (key, cap),
    ).rowcount == 1


def release(conn: sqlite3.Connection, key: str) -> None:
    conn.execute("UPDATE nudges SET count = count - 1 WHERE day=?", (key,))
    conn.execute("DELETE FROM nudges WHERE day=? AND count<=0", (key,))


# ── spontaneous window ────────────────────────────────────────────────────────

def _at(now_dt: datetime, hour_minute: tuple) -> float:
    hour, minute = hour_minute
    return now_dt.replace(hour=hour, minute=minute, second=0, microsecond=0).timestamp()


def send_window(conn: sqlite3.Connection, now_dt: datetime, max_nudges: int = MAX_NUDGES_PER_DAY) -> float:
    """Today's earliest send time, picked at random on the day's first ask.

    With several sends allowed per day, the first window opens within two
    hours so later sends have room; with one, anywhere up to 20:30.
    """
    day = now_dt.strftime("%Y-%m-%d")
    row = conn.execute("SELECT target_ts FROM jitter_targets WHERE day=?", (day,)).fetchone()
    if row:
        return float(row[0])
    low = max(now_dt.timestamp(), _at(now_dt, WINDOW_START))
    end = _at(now_dt, WINDOW_END)
    high = min(end, low + FIRST_WINDOW_MINUTES * 60) if max_nudges > 1 else end
    target = low if low >= high else random.uniform(low, high)
    conn.execute("INSERT OR REPLACE INTO jitter_targets(day, target_ts) VALUES(?, ?)", (day, target))
    return target


def push_back_window(conn: sqlite3.Connection, now_dt: datetime) -> None:
    """Move today's window 1-2.5 hours out (after a send or a held-back gate)."""
    day = now_dt.strftime("%Y-%m-%d")
    target = min(_at(now_dt, WINDOW_END) + 60, now_dt.timestamp() + random.randint(60, 150) * 60)
    conn.execute("INSERT OR REPLACE INTO jitter_targets(day, target_ts) VALUES(?, ?)", (day, target))


# ── retention ─────────────────────────────────────────────────────────────────

def prune(conn: sqlite3.Connection, now: float) -> None:
    """Drop old rows: unlabeled tick events and scans after 30 days, queued
    sessions after 14, closed threads (with their moves and sessions) and
    nudge counters after 90, send windows after 7. Events with a user
    verdict are kept as eval data."""
    day = 86400
    conn.execute(
        "DELETE FROM tick_events WHERE ts < ? AND NOT EXISTS ("
        " SELECT 1 FROM tick_feedback f WHERE f.event_id = tick_events.id)",
        (now - 30 * day,),
    )
    conn.execute("DELETE FROM scans WHERE scanned_at < ?", (now - 30 * day,))
    conn.execute("DELETE FROM dirty WHERE ended_at < ?", (now - 14 * day,))
    closed = "SELECT id FROM threads WHERE status='closed' AND updated_at < ?"
    conn.execute(f"DELETE FROM moves WHERE thread_id IN ({closed})", (now - 90 * day,))
    conn.execute(f"DELETE FROM thread_sessions WHERE thread_id IN ({closed})", (now - 90 * day,))
    conn.execute("DELETE FROM threads WHERE status='closed' AND updated_at < ?", (now - 90 * day,))
    conn.execute("DELETE FROM nudges WHERE substr(day, 1, 10) < ?",
                 (time.strftime("%Y-%m-%d", time.gmtime(now - 90 * day)),))
    conn.execute("DELETE FROM jitter_targets WHERE day < ?",
                 (time.strftime("%Y-%m-%d", time.gmtime(now - 7 * day)),))

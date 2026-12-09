"""The profile-local pulse-lite database: one schema owner, one migration path.

`connect()` brings any older database up to `SCHEMA_VERSION` once (tracked
in `PRAGMA user_version`); later connections skip all DDL.
"""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from typing import Iterator

from . import paths

SCHEMA_VERSION = 3

_TABLES = (
    # Sessions that ended and still need a scan. A failed scan is retried
    # after `retry_at`, behind fresh sessions (`attempts` orders the queue).
    "CREATE TABLE IF NOT EXISTS dirty("
    " session_id TEXT PRIMARY KEY, ended_at REAL NOT NULL,"
    " attempts INTEGER NOT NULL DEFAULT 0, retry_at REAL NOT NULL DEFAULT 0)",
    # Follow-ups extracted from sessions.
    "CREATE TABLE IF NOT EXISTS items("
    " id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL,"
    " text TEXT NOT NULL, evidence TEXT NOT NULL, due TEXT,"
    " explicit INTEGER NOT NULL DEFAULT 0,"
    " session_id TEXT NOT NULL, created_at REAL NOT NULL,"
    " status TEXT NOT NULL DEFAULT 'open', topic TEXT NOT NULL DEFAULT '',"
    " snooze_until REAL NOT NULL DEFAULT 0, score REAL NOT NULL DEFAULT 0,"
    " last_nudged_at REAL)",
    # Per-session scan watermark (msg_count = messages already extracted).
    "CREATE TABLE IF NOT EXISTS scans("
    " session_id TEXT PRIMARY KEY, scanned_at REAL NOT NULL,"
    " items_found INTEGER NOT NULL, tokens INTEGER NOT NULL DEFAULT 0,"
    " msg_count INTEGER NOT NULL DEFAULT 0)",
    # The chat that receives nudges (at most one row).
    "CREATE TABLE IF NOT EXISTS home("
    " session_key TEXT PRIMARY KEY, set_at REAL NOT NULL)",
    # Verified identities of injected nudge rows, excluded from later scans.
    "CREATE TABLE IF NOT EXISTS injected_messages("
    " id INTEGER PRIMARY KEY AUTOINCREMENT,"
    " session_id TEXT NOT NULL, row_id INTEGER,"
    " platform_message_id TEXT, message_uid TEXT,"
    " session_key TEXT NOT NULL DEFAULT '', injected_at REAL NOT NULL)",
    # One row per tick / manual nudge outcome.
    "CREATE TABLE IF NOT EXISTS tick_events("
    " id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL,"
    " day TEXT NOT NULL DEFAULT '', source TEXT NOT NULL DEFAULT 'tick',"
    " status TEXT NOT NULL DEFAULT '', detail TEXT NOT NULL DEFAULT '',"
    " score REAL, reason TEXT NOT NULL DEFAULT '',"
    " scanned_count INTEGER NOT NULL DEFAULT 0,"
    " items_found INTEGER NOT NULL DEFAULT 0,"
    " candidate_count INTEGER NOT NULL DEFAULT 0,"
    " item_ids TEXT NOT NULL DEFAULT '[]', channel TEXT NOT NULL DEFAULT '',"
    " message TEXT NOT NULL DEFAULT '', candidate TEXT NOT NULL DEFAULT '')",
    # User verdicts on individual tick events.
    "CREATE TABLE IF NOT EXISTS tick_feedback("
    " id INTEGER PRIMARY KEY AUTOINCREMENT, event_id INTEGER NOT NULL,"
    " verdict TEXT NOT NULL, note TEXT NOT NULL DEFAULT '',"
    " created_at REAL NOT NULL)",
    # Daily send counters; keys are 'YYYY-MM-DD' (home) and 'YYYY-MM-DD:fb'.
    "CREATE TABLE IF NOT EXISTS nudges("
    " day TEXT PRIMARY KEY, count INTEGER NOT NULL DEFAULT 0)",
    # The day's spontaneous send window.
    "CREATE TABLE IF NOT EXISTS jitter_targets("
    " day TEXT PRIMARY KEY, target_ts REAL NOT NULL)",
    # Item / topic votes (done, cancelled, snooze, liked, meh).
    "CREATE TABLE IF NOT EXISTS feedback("
    " id INTEGER PRIMARY KEY AUTOINCREMENT,"
    " item_id INTEGER, topic TEXT NOT NULL DEFAULT '',"
    " kind TEXT NOT NULL DEFAULT '', vote TEXT NOT NULL,"
    " created_at REAL NOT NULL)",
    # Serendipity signals already used, with their cooldown start.
    "CREATE TABLE IF NOT EXISTS signals_seen("
    " signal_key TEXT PRIMARY KEY, seen_at REAL NOT NULL)",
)

# Columns added after a table's first release, in release order.
_ADDED_COLUMNS = {
    "dirty": (
        ("attempts", "INTEGER NOT NULL DEFAULT 0"),
        ("retry_at", "REAL NOT NULL DEFAULT 0"),
    ),
    "items": (
        ("topic", "TEXT NOT NULL DEFAULT ''"),
        ("snooze_until", "REAL NOT NULL DEFAULT 0"),
        ("score", "REAL NOT NULL DEFAULT 0"),
        ("last_nudged_at", "REAL"),
    ),
    "scans": (("msg_count", "INTEGER NOT NULL DEFAULT 0"),),
    "tick_events": (
        ("message", "TEXT NOT NULL DEFAULT ''"),
        ("candidate", "TEXT NOT NULL DEFAULT ''"),
    ),
}

# Backfills that run once, when their column is first added.
_BACKFILLS = {
    # A delivered item was nudged around when it was extracted.
    ("items", "last_nudged_at"):
        "UPDATE items SET last_nudged_at = created_at WHERE status = 'delivered'",
}

# One-time data repairs, run when a database is upgraded past the version.
_DATA_UPGRADES = {
    # Older manual nudges could record channel 'fallback' on a not_live row,
    # though a manual nudge never hands off to Bot Chat. Clear it so every
    # fallback channel means a real handoff.
    2: ("UPDATE tick_events SET channel = '' WHERE source = 'nudge'"
        " AND channel IN ('fallback', 'fallback_handoff')",),
}

_INDEXES = (
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_injected_messages_session_row"
    " ON injected_messages(session_id, row_id) WHERE row_id IS NOT NULL",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_injected_messages_session_uid"
    " ON injected_messages(session_id, message_uid) WHERE message_uid IS NOT NULL",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_injected_messages_session_pmid"
    " ON injected_messages(session_id, platform_message_id)"
    " WHERE platform_message_id IS NOT NULL",
    "CREATE INDEX IF NOT EXISTS idx_tick_feedback_event_id ON tick_feedback(event_id)",
    "CREATE INDEX IF NOT EXISTS idx_tick_events_ts ON tick_events(ts)",
    "CREATE INDEX IF NOT EXISTS idx_items_status ON items(status)",
)


def _user_version(conn: sqlite3.Connection) -> int:
    return int(conn.execute("PRAGMA user_version").fetchone()[0])


def _migrate(conn: sqlite3.Connection) -> None:
    conn.execute("BEGIN IMMEDIATE")
    try:
        version = _user_version(conn)
        if version < SCHEMA_VERSION:  # another process may have won
            for ddl in _TABLES:
                conn.execute(ddl)
            for table, columns in _ADDED_COLUMNS.items():
                present = {r[1] for r in conn.execute(f"PRAGMA table_info({table})")}
                for name, decl in columns:
                    if name in present:
                        continue
                    conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")
                    backfill = _BACKFILLS.get((table, name))
                    if backfill:
                        conn.execute(backfill)
            for target, statements in sorted(_DATA_UPGRADES.items()):
                if version < target:
                    for sql in statements:
                        conn.execute(sql)
            for ddl in _INDEXES:
                conn.execute(ddl)
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def connect() -> sqlite3.Connection:
    """Open this profile's database, migrating it first when it is older."""
    conn = sqlite3.connect(str(paths.db_path()), timeout=10)
    try:
        if _user_version(conn) < SCHEMA_VERSION:
            _migrate(conn)
    except BaseException:
        conn.close()
        raise
    return conn


@contextmanager
def opened() -> Iterator[sqlite3.Connection]:
    """A connection that is closed on exit (uncommitted work is discarded)."""
    conn = connect()
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def transaction() -> Iterator[sqlite3.Connection]:
    """A write transaction (`BEGIN IMMEDIATE`): committed on normal exit,
    including an early `return` from the block, rolled back on an exception."""
    with opened() as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except BaseException:
            conn.rollback()
            raise
        conn.commit()

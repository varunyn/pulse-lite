"""The profile-local pulse-lite database: one schema owner, one migration path.

`connect()` brings any older database up to `SCHEMA_VERSION` once (tracked
in `PRAGMA user_version`); later connections skip all DDL.
"""
from __future__ import annotations

import json
import sqlite3
import time
from contextlib import contextmanager
from typing import Callable, Dict, Iterator, Tuple, Union

from . import paths

SCHEMA_VERSION = 7

_TABLES = (
    # Sessions that ended and still need a scan. A failed scan is retried
    # after `retry_at`, behind fresh sessions (`attempts` orders the queue).
    "CREATE TABLE IF NOT EXISTS dirty("
    " session_id TEXT PRIMARY KEY, ended_at REAL NOT NULL,"
    " attempts INTEGER NOT NULL DEFAULT 0, retry_at REAL NOT NULL DEFAULT 0)",
    # Ongoing situations in the user's life, maintained by the planner.
    # `steps` is a JSON list of {"text", "done"}; a done step stays done
    # until the user unticks it (`threads.apply`, `threads.set_step`).
    "CREATE TABLE IF NOT EXISTS threads("
    " id INTEGER PRIMARY KEY AUTOINCREMENT, situation TEXT NOT NULL,"
    " known TEXT NOT NULL DEFAULT '[]', unknown TEXT NOT NULL DEFAULT '[]',"
    " horizon TEXT NOT NULL DEFAULT 'none', review_at REAL NOT NULL DEFAULT 0,"
    " status TEXT NOT NULL DEFAULT 'active', closed_reason TEXT NOT NULL DEFAULT '',"
    " snooze_until REAL NOT NULL DEFAULT 0, created_at REAL NOT NULL,"
    " updated_at REAL NOT NULL, touched_at REAL NOT NULL, last_nudged_at REAL,"
    " title TEXT NOT NULL DEFAULT '', steps TEXT NOT NULL DEFAULT '[]')",
    # The sessions (and the words) a thread was built from.
    "CREATE TABLE IF NOT EXISTS thread_sessions("
    " thread_id INTEGER NOT NULL, session_id TEXT NOT NULL, evidence TEXT NOT NULL,"
    " PRIMARY KEY(thread_id, session_id))",
    # Possible messages for a thread. A re-plan supersedes the planned ones;
    # sent moves are history and never rewritten, except for their reply
    # outcome: a move sent into the home chat (`session_key`) is judged
    # `engaged` or `ignored` once (`threads.resolve_outcomes`).
    "CREATE TABLE IF NOT EXISTS moves("
    " id INTEGER PRIMARY KEY AUTOINCREMENT, thread_id INTEGER NOT NULL,"
    " kind TEXT NOT NULL, brief TEXT NOT NULL, why TEXT NOT NULL DEFAULT '',"
    " not_before REAL NOT NULL, expires REAL NOT NULL,"
    " state TEXT NOT NULL DEFAULT 'planned',"
    " created_at REAL NOT NULL, sent_at REAL, outcome TEXT NOT NULL DEFAULT '',"
    " event_id INTEGER, session_key TEXT NOT NULL DEFAULT '', replied_at REAL)",
    # Legacy follow-ups (schema <= 3). Read-only since v0.5: migrated to
    # threads and kept one release for dashboard history.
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
    # Thread votes (done, stop, snooze, liked, meh). item_id/topic/kind are
    # from schema <= 3 votes.
    "CREATE TABLE IF NOT EXISTS feedback("
    " id INTEGER PRIMARY KEY AUTOINCREMENT,"
    " item_id INTEGER, topic TEXT NOT NULL DEFAULT '',"
    " kind TEXT NOT NULL DEFAULT '', vote TEXT NOT NULL,"
    " created_at REAL NOT NULL, thread_id INTEGER)",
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
        ("thread_id", "INTEGER"),
        ("move_id", "INTEGER"),
        ("replanned", "INTEGER NOT NULL DEFAULT 0"),
        ("why_now", "TEXT NOT NULL DEFAULT ''"),
    ),
    "feedback": (("thread_id", "INTEGER"),),
    "threads": (
        ("title", "TEXT NOT NULL DEFAULT ''"),
        ("steps", "TEXT NOT NULL DEFAULT '[]'"),
    ),
    "moves": (
        ("session_key", "TEXT NOT NULL DEFAULT ''"),
        ("replied_at", "REAL"),
    ),
}

# Backfills that run once, when their column is first added.
_BACKFILLS = {
    # A delivered item was nudged around when it was extracted.
    ("items", "last_nudged_at"):
        "UPDATE items SET last_nudged_at = created_at WHERE status = 'delivered'",
}

def _items_to_threads(conn: sqlite3.Connection) -> None:
    """v4: each active non-promise item becomes a thread with no moves and a
    past `review_at`, so the first tick re-plans it. Hermes' own promises are
    not carried over: they were never something a message could deliver."""
    now = time.time()
    rows = conn.execute(
        "SELECT id, text, evidence, due, session_id, created_at FROM items"
        " WHERE status IN ('open', 'delivered') AND kind != 'promise' ORDER BY id"
    ).fetchall()
    for _item_id, text, evidence, due, session_id, created_at in rows:
        horizon = due[:10] if isinstance(due, str) and len(due) >= 10 else "none"
        thread_id = conn.execute(
            "INSERT INTO threads(situation, known, horizon, review_at, created_at,"
            " updated_at, touched_at) VALUES(?, ?, ?, 0, ?, ?, ?)",
            (text, json.dumps([evidence], ensure_ascii=False), horizon,
             created_at, now, created_at),
        ).lastrowid
        conn.execute(
            "INSERT OR IGNORE INTO thread_sessions(thread_id, session_id, evidence) VALUES(?, ?, ?)",
            (thread_id, session_id, evidence),
        )


def _drop_tool_moves(conn: sqlite3.Connection) -> None:
    """v5: moves are sendable from text alone. Planned `inform` moves (which
    needed tools and could never be sent) are superseded and their threads
    re-planned on the next tick, and the `needs_tools` column goes."""
    conn.execute("UPDATE threads SET review_at = 0 WHERE id IN"
                 " (SELECT thread_id FROM moves WHERE state='planned' AND kind='inform')")
    conn.execute("UPDATE moves SET state='superseded' WHERE state='planned' AND kind='inform'")
    if "needs_tools" in {r[1] for r in conn.execute("PRAGMA table_info(moves)")}:
        conn.execute("ALTER TABLE moves DROP COLUMN needs_tools")


# One-time data repairs, run when a database is upgraded past the version.
_DATA_UPGRADES: Dict[int, Tuple[Union[str, Callable[[sqlite3.Connection], None]], ...]] = {
    # Older manual nudges could record channel 'fallback' on a not_live row,
    # though a manual nudge never hands off to Bot Chat. Clear it so every
    # fallback channel means a real handoff.
    2: ("UPDATE tick_events SET channel = '' WHERE source = 'nudge'"
        " AND channel IN ('fallback', 'fallback_handoff')",),
    4: (_items_to_threads, "DROP TABLE IF EXISTS signals_seen"),
    5: (_drop_tool_moves,),
    # Moves already delivered into the home chat (per the ledger) get the
    # home chat's key, so replies to them are judged like new sends.
    6: ("UPDATE moves SET session_key = COALESCE((SELECT session_key FROM home LIMIT 1), '')"
        " WHERE state = 'sent' AND session_key = '' AND id IN (SELECT move_id FROM tick_events"
        " WHERE status = 'delivered' AND channel = 'home' AND move_id IS NOT NULL)",),
    # Threads gained a title and steps: re-plan every active thread on the
    # next tick so each gets them.
    7: ("UPDATE threads SET review_at = 0 WHERE status = 'active'",),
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
    "CREATE INDEX IF NOT EXISTS idx_threads_status ON threads(status)",
    "CREATE INDEX IF NOT EXISTS idx_moves_thread_state ON moves(thread_id, state)",
    "CREATE INDEX IF NOT EXISTS idx_moves_awaiting_reply ON moves(sent_at)"
    " WHERE state='sent' AND outcome='' AND session_key != ''",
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
                    for step in statements:
                        step(conn) if callable(step) else conn.execute(step)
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

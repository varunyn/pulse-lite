"""Read-only queries against Hermes' own session store (`<home>/state.db`)."""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

from . import paths, transcripts


@contextmanager
def read_only(db: Optional[Path] = None, *, timeout: float = 5) -> Iterator[sqlite3.Connection]:
    conn = sqlite3.connect(f"file:{db or paths.home() / 'state.db'}?mode=ro", uri=True,
                           timeout=timeout)
    try:
        yield conn
    finally:
        conn.close()


def session_source(session_id: str) -> str:
    """The session's source (cli, cron, telegram, ...), '' when unreadable."""
    try:
        with read_only() as db:
            row = db.execute("SELECT source FROM sessions WHERE id=?", (session_id,)).fetchone()
    except Exception:  # noqa: BLE001 - fail open: an unreadable store still scans
        return ""
    return str(row[0] or "") if row else ""


def session_exists(session_id: str) -> Optional[bool]:
    """Whether Hermes has a row for the session; None when the store is unreadable.

    A missing row is final: `hermes sessions export` reads the same store, so
    a session Hermes never persisted can never be exported.
    """
    try:
        with read_only() as db:
            return db.execute("SELECT 1 FROM sessions WHERE id=?", (session_id,)).fetchone() is not None
    except Exception:  # noqa: BLE001
        return None


def message_baseline(session_key: str) -> Optional[int]:
    """The newest message rowid in *session_key*'s sessions, None when unreadable."""
    if not session_key:
        return None
    try:
        with read_only() as db:
            row = db.execute(
                "SELECT COALESCE(MAX(m.rowid), 0)"
                " FROM messages m JOIN sessions s ON s.id = m.session_id"
                " WHERE s.session_key = ?",
                (session_key,),
            ).fetchone()
    except Exception:  # noqa: BLE001
        return None
    return int(row[0] or 0) if row else 0


def find_injected_row(
    session_key: str,
    text: str,
    *,
    after_rowid: int,
) -> Tuple[Optional[Dict[str, Any]], bool]:
    """The persisted user-role row for an injection, and whether the store was readable.

    Only rows strictly after *after_rowid* with the exact text qualify. When
    Hermes records gateway metadata, a row must also carry this plugin's
    admission identity pinned to *session_key* or be an
    `internal_notification`, so a concurrent human turn with
    the same words is never mistaken for a routed delivery.
    """
    if not session_key or not text:
        return None, False
    expected = text.strip()
    try:
        with read_only() as db:
            cols = {r[1] for r in db.execute("PRAGMA table_info(messages)").fetchall()}
            row_id_expr = "m.id" if "id" in cols else "m.rowid"
            pmid_expr = "m.platform_message_id" if "platform_message_id" in cols else "NULL"
            kind_expr = "m.display_kind" if "display_kind" in cols else "NULL"
            uid_expr = "m.message_uid" if "message_uid" in cols else "NULL"
            rows = db.execute(
                f"SELECT {row_id_expr}, m.session_id, m.content, {pmid_expr}, {kind_expr}, {uid_expr}"
                " FROM messages m JOIN sessions s ON s.id = m.session_id"
                " WHERE s.session_key = ? AND m.role = 'user' AND m.rowid > ?"
                " ORDER BY m.rowid ASC",
                (session_key, after_rowid),
            ).fetchall()
    except Exception:  # noqa: BLE001
        return None, False
    metadata_supported = "platform_message_id" in cols or "display_kind" in cols
    for row_id, msg_sid, content, pmid, display_kind, uid in rows:
        if str(content or "").strip() != expected:
            continue
        pmid_str = pmid.strip() if isinstance(pmid, str) and pmid.strip() else None
        if pmid_str is not None:
            pinned_key = transcripts.gateway_pmid_session_key(pmid_str)
            if pinned_key is None or (pinned_key and pinned_key != session_key):
                continue
        elif metadata_supported and display_kind != "internal_notification":
            continue
        return {
            "session_id": str(msg_sid or ""),
            "row_id": int(row_id),
            "platform_message_id": pmid_str,
            "message_uid": uid.strip() if isinstance(uid, str) and uid.strip() else None,
            "session_key": session_key,
        }, True
    return None, True


def session_titles(
    hermes_home: Path, *, oldest: float, newest: float, limit: int,
) -> List[Tuple[Any, str, float, str]]:
    """(id, title, started_at, source) of titled non-cron sessions, newest first."""
    state_db = hermes_home / "state.db"
    if not state_db.exists():
        return []
    try:
        with read_only(state_db, timeout=3) as db:
            return db.execute(
                "SELECT id, title, started_at, source FROM sessions"
                " WHERE source != 'cron' AND title IS NOT NULL AND title != ''"
                " AND started_at BETWEEN ? AND ?"
                " ORDER BY started_at DESC LIMIT ?",
                (oldest, newest, limit),
            ).fetchall()
    except Exception:  # noqa: BLE001
        return []

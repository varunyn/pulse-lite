"""Read-only queries against Hermes' own session store (`<home>/state.db`).

Only the home-chat queries live here (verifying an injection, finding the
user's reply to one): they need every session of a gateway `session_key`,
which Hermes' public storage interface does not offer (`transcripts` reads
sessions through that interface)."""
from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Dict, Iterator, Optional, Tuple

from . import paths, transcripts


@contextmanager
def read_only(db: Optional[Path] = None, *, timeout: float = 5) -> Iterator[sqlite3.Connection]:
    conn = sqlite3.connect(f"file:{db or paths.home() / 'state.db'}?mode=ro", uri=True,
                           timeout=timeout)
    try:
        yield conn
    finally:
        conn.close()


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


def first_reply(session_key: str, *, after: float, until: float) -> Tuple[Optional[float], bool]:
    """When the user first typed into *session_key*'s sessions in (after,
    until], and whether the store was readable.

    Only genuine user turns count. Rows Hermes marks with a `display_kind`
    (plugin notifications such as pulse-lite's own nudge, finished processes
    or delegations, model switches) are system-authored, except `steer`, which
    the user typed mid-turn; so are rows carrying a gateway admission
    identity (a JSON-list `platform_message_id`). A store without message
    timestamps cannot answer and reports unreadable.
    """
    if not session_key:
        return None, False
    try:
        with read_only() as db:
            cols = {r[1] for r in db.execute("PRAGMA table_info(messages)").fetchall()}
            if "timestamp" not in cols:
                return None, False
            genuine = ""
            if "display_kind" in cols:
                genuine += " AND (m.display_kind IS NULL OR m.display_kind = 'steer')"
            if "platform_message_id" in cols:
                genuine += " AND (m.platform_message_id IS NULL OR m.platform_message_id NOT LIKE '[%')"
            row = db.execute(
                "SELECT MIN(m.timestamp) FROM messages m JOIN sessions s ON s.id = m.session_id"
                " WHERE s.session_key = ? AND m.role = 'user'"
                " AND m.timestamp > ? AND m.timestamp <= ?" + genuine,
                (session_key, after, until),
            ).fetchone()
    except Exception:  # noqa: BLE001
        return None, False
    return (float(row[0]) if row and row[0] is not None else None), True

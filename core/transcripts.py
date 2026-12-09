"""Session transcripts: export, rendering, and exclusion of injected nudges.

Nudges injected into the home chat are plain text, so a later scan of that
chat would otherwise re-extract the nudge as a fresh follow-up. Each
verified injection is recorded by its session-scoped row identity, and
`exclude_injected()` drops those rows (plus the assistant's reply to them)
before extraction.
"""
from __future__ import annotations

import json
import logging
import os
import subprocess
import time
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

from . import clock, paths, store

logger = logging.getLogger(__name__)

EXPORT_TIMEOUT = 30
MESSAGE_CHARS = 2000

# Transcripts injected before plain-text injection (v0.3.3) start with this
# framing line; it is still recognised so old history stays excluded.
LEGACY_NUDGE_PREFIX = (
    "[System proactive nudge from pulse-lite — deliver or adapt this brief "
    "reminder for the user in your own voice. It is addressed to the user, not to you.]\n\n"
)

Identity = Tuple[str, str, Any]  # (kind, session_id, value), kind in row/pmid/uid


# ── export ────────────────────────────────────────────────────────────────────

def _hermes_bin() -> List[str]:
    override = os.environ.get("HERMES_CLI")
    if override and Path(override).exists():
        return [override]
    hermes_home = paths.home()
    roots = [hermes_home]
    if hermes_home.parent.name == "profiles":
        roots.append(hermes_home.parent.parent)
    for root in roots:
        direct = root / "hermes-agent" / "venv" / "bin" / "hermes"
        if direct.exists():
            return [str(direct)]
        for candidate in sorted(root.glob("hermes-agent/venv*/bin/hermes")):
            return [str(candidate)]
    return ["hermes"]


def _message_entry(message: Any, row_session_id: str) -> Optional[Dict[str, Any]]:
    if not isinstance(message, dict) or message.get("role") not in ("user", "assistant"):
        return None
    content = message.get("content")
    if isinstance(content, list):
        content = " ".join(str(p.get("text", "")) for p in content if isinstance(p, dict))
    if not isinstance(content, str) or not content.strip():
        return None
    entry: Dict[str, Any] = {"role": message["role"], "content": content.strip()}
    ts = message.get("timestamp")
    if isinstance(ts, (int, float)):
        entry["timestamp"] = float(ts)
    msg_sid = message.get("session_id") or row_session_id
    if isinstance(msg_sid, str) and msg_sid:
        entry["session_id"] = msg_sid
    msg_id = message.get("id")
    if isinstance(msg_id, int) and not isinstance(msg_id, bool):
        entry["id"] = msg_id
    for meta_key in ("platform_message_id", "display_kind", "message_uid"):
        value = message.get(meta_key)
        if isinstance(value, str) and value.strip():
            entry[meta_key] = value.strip()
    return entry


def export_messages(session_id: str) -> Tuple[List[Dict[str, Any]], bool]:
    """User/assistant messages via `hermes sessions export`; (messages, ok).

    ok=False means the export failed and the caller keeps the session queued.
    """
    try:
        done = subprocess.run(
            _hermes_bin()
            + ["sessions", "export", "--session-id", str(session_id), "--format", "jsonl", "-"],
            capture_output=True, text=True, timeout=EXPORT_TIMEOUT,
            env={**os.environ, "HERMES_HOME": str(paths.home())},
        )
    except Exception:  # noqa: BLE001
        return [], False
    if getattr(done, "returncode", 1) != 0:
        return [], False
    messages: List[Dict[str, Any]] = []
    for line in (done.stdout or "").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except ValueError:
            continue
        row_session_id = row.get("id") or row.get("session_id") or session_id
        for message in row.get("messages") or []:
            entry = _message_entry(message, row_session_id)
            if entry is not None:
                messages.append(entry)
    return messages, True


# ── rendering ─────────────────────────────────────────────────────────────────

def _date_stamp(ts: Any) -> str:
    if not isinstance(ts, (int, float)):
        return ""
    try:
        return f" ({clock.from_ts(ts).strftime('%a %Y-%m-%d')})"
    except (OverflowError, OSError, ValueError):  # a corrupt timestamp only loses the date
        return ""


def render(messages: List[Dict[str, Any]], limit: int) -> str:
    """Numbered, dated transcript lines, keeping the last *limit* characters."""
    lines = []
    for i, m in enumerate(messages):
        who = "User" if m["role"] == "user" else "Hermes"
        lines.append(f"[{i}] {who}{_date_stamp(m.get('timestamp'))}: {m['content'][:MESSAGE_CHARS]}")
    text = "\n".join(lines)
    return text[-limit:] if len(text) > limit else text


def reference_time(messages: List[Dict[str, Any]]) -> str:
    """The local instant relative dates resolve against: the newest message
    timestamp when the export carries them, else now."""
    stamps = [float(m["timestamp"]) for m in messages
              if isinstance(m.get("timestamp"), (int, float))]
    instant = clock.from_ts(max(stamps)) if stamps else clock.now()
    return instant.strftime("%Y-%m-%d %H:%M %A") + " " + (instant.tzname() or clock.TIMEZONE)


def has_user_message(messages: Iterable[Dict[str, Any]]) -> bool:
    return any(m.get("role") == "user" and str(m.get("content") or "").strip() for m in messages)


# ── injected nudges ───────────────────────────────────────────────────────────

def gateway_pmid_session_key(pmid: Any) -> Optional[str]:
    """The pinned session key ('' when unpinned) if *pmid* is pulse-lite's
    gateway admission identity `["plugin", "pulse-lite", <key>]`, else None."""
    if not isinstance(pmid, str) or not pmid.startswith("["):
        return None
    try:
        parsed = json.loads(pmid)
    except ValueError:
        return None
    if isinstance(parsed, list) and len(parsed) >= 2 and parsed[:2] == ["plugin", paths.PLUGIN_ID]:
        return str(parsed[2]) if len(parsed) >= 3 and parsed[2] is not None else ""
    return None


def record_injected(identity: Dict[str, Any]) -> None:
    """Remember a verified injected row's session-scoped identity."""
    sid = str(identity.get("session_id") or "").strip()
    pmid = str(identity.get("platform_message_id") or "").strip() or None
    uid = str(identity.get("message_uid") or "").strip() or None
    raw_row = identity.get("row_id")
    row_id = int(raw_row) if raw_row is not None and not isinstance(raw_row, bool) else None
    if not sid or (row_id is None and pmid is None and uid is None):
        return
    try:
        with store.transaction() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO injected_messages"
                " (session_id, row_id, platform_message_id, message_uid, session_key, injected_at)"
                " VALUES(?, ?, ?, ?, ?, ?)",
                (sid, row_id, pmid, uid, str(identity.get("session_key") or ""), time.time()),
            )
    except Exception:  # noqa: BLE001 - exclusion is best-effort, never block delivery
        logger.exception("pulse-lite: record_injected failed")


def injected_identities(session_ids: Optional[Set[str]] = None) -> Set[Identity]:
    query = "SELECT session_id, row_id, platform_message_id, message_uid FROM injected_messages"
    params: Tuple[str, ...] = ()
    if session_ids:
        params = tuple(sorted(session_ids))
        query += f" WHERE session_id IN ({','.join('?' * len(params))})"
    try:
        with store.opened() as conn:
            rows = conn.execute(query, params).fetchall()
    except Exception:  # noqa: BLE001
        return set()
    identities: Set[Identity] = set()
    for sid, rid, pmid, uid in rows:
        sid = str(sid or "")
        if not sid:
            continue
        if rid is not None:
            identities.add(("row", sid, int(rid)))
        if pmid:
            identities.add(("pmid", sid, str(pmid)))
        if uid:
            identities.add(("uid", sid, str(uid)))
    return identities


def is_injected(message: Dict[str, Any], identities: Set[Identity], *, session_id: str = "") -> bool:
    if str(message.get("content") or "").startswith(LEGACY_NUDGE_PREFIX):
        return True
    pmid = message.get("platform_message_id")
    if gateway_pmid_session_key(pmid) is not None:
        return True
    msg_sid = str(message.get("session_id") or session_id or "")
    if not msg_sid or not identities:
        return False
    msg_id = message.get("id")
    if isinstance(msg_id, int) and not isinstance(msg_id, bool) and ("row", msg_sid, msg_id) in identities:
        return True
    if isinstance(pmid, str) and pmid and ("pmid", msg_sid, pmid) in identities:
        return True
    uid = message.get("message_uid")
    return isinstance(uid, str) and bool(uid) and ("uid", msg_sid, uid) in identities


def exclude_injected(
    messages: List[Dict[str, Any]],
    identities: Optional[Set[Identity]] = None,
    *,
    session_id: str = "",
) -> List[Dict[str, Any]]:
    """Drop injected nudges and the assistant output until the next genuine user message."""
    if identities is None:
        sids = {str(m["session_id"]) for m in messages if isinstance(m, dict) and m.get("session_id")}
        if session_id:
            sids.add(session_id)
        identities = injected_identities(sids or None)
    kept: List[Dict[str, Any]] = []
    in_synthetic_turn = False
    for message in messages:
        role = message.get("role")
        if role == "user":
            in_synthetic_turn = is_injected(message, identities, session_id=session_id)
            if in_synthetic_turn:
                continue
        elif in_synthetic_turn and role == "assistant":
            continue
        kept.append(message)
    return kept

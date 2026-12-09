"""Pulse-lite Step 1: read-only follow-up scanner.

Reads an ended session's transcript (via the stable `hermes sessions export`
contract, same as hermes-handoff) and asks the host's own auxiliary model to
note what is worth following up on: commitments (user will do), promises
(Hermes will do), watches (tell me when X changes).

One LLM call per `scan` invocation, manual only. Nothing runs in the
background in Step 1, nothing sends a message anywhere. Results go to a
profile-local sqlite db for review.
"""
from __future__ import annotations

import json
import logging
import os
import random
import re
import sqlite3
import subprocess
import time
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

TRANSCRIPT_CHARS = 24000
EXPORT_TIMEOUT = 30
MAX_ITEMS = 6
SCHEMA_VERSION = 1
MIN_SCAN_MESSAGES = 2

INJECTION_PERMISSION_DETAIL = (
    "Gateway injection permission denied. Enable "
    "plugins.entries.pulse-lite.allow_gateway_injection for this profile."
)
INJECTION_UNVERIFIED_DETAIL = "Gateway accepted the nudge, but transcript verification was unavailable."
# Legacy framing prefix, kept only so transcripts injected before plain-text
# injection (v0.3.3) are still recognised and excluded by the scanner. New
# injections are plain text; see record_injected().
_GATEWAY_NUDGE_PREFIX = (
    "[System proactive nudge from pulse-lite — deliver or adapt this brief "
    "reminder for the user in your own voice. It is addressed to the user, not to you.]\n\n"
)


class InjectionOutcome(Enum):
    DELIVERED = "delivered"
    UNVERIFIED = "unverified"
    UNAVAILABLE = "unavailable"
    PERMISSION_DENIED = "permission_denied"

    def __bool__(self) -> bool:
        return self is InjectionOutcome.DELIVERED


KINDS = ("commitment", "promise", "watch", "curiosity")

PROMPT = """You read part of a conversation between the user and Hermes, their AI assistant, and note what is worth following up on or resurfacing later.

The conversation is between the <<<chat MARK and chat MARK>>> lines, where MARK is a random word.

Return a JSON object {"items": [...]} with at most 6 items. Most conversations have nothing worth keeping: then return {"items": []}.

Each item has:
- "kind", one of:
  - "commitment": the user said they will do something, or asked to be reminded. Only from the user's own lines.
  - "promise": Hermes said it will do something later or come back to something. Only from Hermes's lines. Work finished in the conversation is not a promise.
  - "watch": the user asked to be told when something in the world changes. Only from the user's own lines.
  - "curiosity": a specific topic, book, show, tool, or open question the user showed genuine interest in that could be worth a serendipitous follow-up days or weeks later. Only from the user's own lines.
- "topic": 1-3 lowercase words naming the subject (e.g. "geopolitics", "home studio", "hermes cron").
- "text": one short sentence in the third person ("The user will ...", "Hermes will ...", "The user is curious about ...").
- "evidence": the exact words it comes from, copied from one line, at most 200 characters.
- "due": only when a day or time was actually said for it: "YYYY-MM-DD", or "YYYY-MM-DDTHH:MM" when a time was said, in the user's local time. Otherwise null. Never guess a date.
- "explicit": true when said outright, false when inferred.

Leave out small talk, questions answered on the spot, details of the task being worked on, and anything only in tool lines.
"""


def home() -> Path:
    # Most reliable first: derive from this file's own location, which is
    # always <home>/plugins/<name> or <home>/profiles/<p>/plugins/<name>.
    # The context override and $HERMES_HOME can point at the wrong home
    # (root vs profile) depending on which process asks.
    try:
        here = Path(__file__).resolve()
        if here.parent.parent.name == "plugins":
            return here.parent.parent.parent
    except Exception:  # noqa: BLE001
        pass
    try:
        from hermes_constants import get_hermes_home_override  # type: ignore
        override = get_hermes_home_override()
        if override:
            return Path(override)
    except Exception:  # noqa: BLE001
        pass
    return Path(os.environ.get("HERMES_HOME") or Path.home() / ".hermes")


def data_dir() -> Path:
    path = home() / "pulse-lite"
    path.mkdir(parents=True, exist_ok=True)
    return path


def db_path() -> Path:
    return data_dir() / "pulse-lite.db"


def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path()), timeout=10)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS dirty("
        " session_id TEXT PRIMARY KEY, ended_at REAL NOT NULL)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS items("
        " id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL,"
        " text TEXT NOT NULL, evidence TEXT NOT NULL, due TEXT,"
        " explicit INTEGER NOT NULL DEFAULT 0,"
        " session_id TEXT NOT NULL, created_at REAL NOT NULL,"
        " status TEXT NOT NULL DEFAULT 'open', topic TEXT NOT NULL DEFAULT '',"
        " snooze_until REAL NOT NULL DEFAULT 0, score REAL NOT NULL DEFAULT 0,"
        " last_nudged_at REAL)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS scans("
        " session_id TEXT PRIMARY KEY, scanned_at REAL NOT NULL,"
        " items_found INTEGER NOT NULL, tokens INTEGER NOT NULL DEFAULT 0)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS home("
        " session_key TEXT PRIMARY KEY, set_at REAL NOT NULL)"
    )
    _ensure_injected_messages_table(conn)
    _ensure_nudges_table(conn)
    _ensure_jitter_table(conn)
    conn.commit()
    from . import serendipity
    serendipity.ensure_tables(conn)
    return conn


def _ensure_injected_messages_table(conn: sqlite3.Connection) -> None:
    """Create storage for verified, session-scoped message identities."""
    conn.execute(
        "CREATE TABLE IF NOT EXISTS injected_messages("
        " id INTEGER PRIMARY KEY AUTOINCREMENT,"
        " session_id TEXT NOT NULL,"
        " row_id INTEGER,"
        " platform_message_id TEXT,"
        " message_uid TEXT,"
        " session_key TEXT NOT NULL DEFAULT '',"
        " injected_at REAL NOT NULL)"
    )
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_injected_messages_session_row"
        " ON injected_messages(session_id, row_id) WHERE row_id IS NOT NULL"
    )
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_injected_messages_session_uid"
        " ON injected_messages(session_id, message_uid) WHERE message_uid IS NOT NULL"
    )
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_injected_messages_session_pmid"
        " ON injected_messages(session_id, platform_message_id) WHERE platform_message_id IS NOT NULL"
    )


def _session_source(session_id: str) -> str:
    """The session's source (cli, cron, telegram, ...), '' when unreadable."""
    try:
        db = sqlite3.connect(f"file:{home() / 'state.db'}?mode=ro", uri=True, timeout=5)
        try:
            row = db.execute("SELECT source FROM sessions WHERE id=?", (session_id,)).fetchone()
        finally:
            db.close()
        return str(row[0] or "") if row else ""
    except Exception:  # noqa: BLE001 - fail open: an unreadable store still scans
        return ""


def mark_dirty(session_id: str) -> None:
    if not session_id:
        return
    if _session_source(session_id) == "cron":
        return  # cron's own runs (including this plugin's ticks) carry no follow-ups
    try:
        conn = connect()
        try:
            conn.execute(
                "INSERT INTO dirty(session_id, ended_at) VALUES(?, ?)"
                " ON CONFLICT(session_id) DO UPDATE SET"
                " ended_at = max(excluded.ended_at, dirty.ended_at + 0.000001)",
                (session_id, time.time()),
            )
            conn.commit()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001 - marking dirty must never break a session end
        logger.exception("pulse-lite: mark_dirty failed")


def dirty_list(limit: int = 50) -> List[Dict[str, Any]]:
    try:
        conn = connect()
        try:
            rows = conn.execute(
                "SELECT session_id, ended_at FROM dirty ORDER BY ended_at LIMIT ?",
                (limit,),
            ).fetchall()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return []
    return [{"session_id": r[0], "ended_at": r[1]} for r in rows]


def _hermes_bin() -> List[str]:
    override = os.environ.get("HERMES_CLI")
    if override and Path(override).exists():
        return [override]
    roots = [home()]
    if home().parent.name == "profiles":
        roots.append(home().parent.parent)
    for root in roots:
        direct = root / "hermes-agent" / "venv" / "bin" / "hermes"
        if direct.exists():
            return [str(direct)]
        for candidate in sorted(root.glob("hermes-agent/venv*/bin/hermes")):
            return [str(candidate)]
    return ["hermes"]


def export_messages(session_id: str) -> tuple[List[Dict[str, Any]], bool]:
    """Export transcript; (messages, ok). ok=False keeps the dirty row for retry."""
    try:
        done = subprocess.run(
            _hermes_bin()
            + ["sessions", "export", "--session-id", str(session_id), "--format", "jsonl", "-"],
            capture_output=True, text=True, timeout=EXPORT_TIMEOUT,
            env={**os.environ, "HERMES_HOME": str(home())},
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
            if not isinstance(message, dict) or message.get("role") not in ("user", "assistant"):
                continue
            content = message.get("content")
            if isinstance(content, list):
                content = " ".join(
                    str(p.get("text", "")) for p in content if isinstance(p, dict)
                )
            if isinstance(content, str) and content.strip():
                entry: Dict[str, Any] = {"role": message["role"], "content": content.strip()}
                msg_sid = message.get("session_id") or row_session_id
                if isinstance(msg_sid, str) and msg_sid:
                    entry["session_id"] = msg_sid
                msg_id = message.get("id")
                if isinstance(msg_id, int) and not isinstance(msg_id, bool):
                    entry["id"] = msg_id
                for meta_key in ("platform_message_id", "display_kind", "message_uid"):
                    val = message.get(meta_key)
                    if isinstance(val, str) and val.strip():
                        entry[meta_key] = val.strip()
                messages.append(entry)
    return messages, True


def _transcript(messages: List[Dict[str, str]], limit: int) -> str:
    lines = []
    for i, m in enumerate(messages):
        who = "User" if m["role"] == "user" else "Hermes"
        lines.append(f"[{i}] {who}: {m['content'][:2000]}")
    text = "\n".join(lines)
    if len(text) > limit:
        text = text[-limit:]
    return text


def format_gateway_nudge(text: str) -> str:
    """Return the reminder exactly as it should appear in the home chat.

    Plain text only: the chat UI shows injected user-role content verbatim, so
    any framing line would be visible to the user. Synthetic turns are instead
    identified via Hermes durable gateway metadata and/or persisted row/session
    identity recorded by record_injected().
    """
    return text


def _parse_pulse_lite_gateway_pmid(pmid: Any) -> Optional[str]:
    """Return the pinned session_key (possibly '') if *pmid* is pulse-lite's
    Hermes gateway admission identity ``["plugin", "pulse-lite", ...]``, else None."""
    if not isinstance(pmid, str) or not pmid.startswith("["):
        return None
    try:
        parsed = json.loads(pmid)
    except ValueError:
        return None
    if (
        isinstance(parsed, list)
        and len(parsed) >= 2
        and parsed[0] == "plugin"
        and parsed[1] == "pulse-lite"
    ):
        return str(parsed[2]) if len(parsed) >= 3 and parsed[2] is not None else ""
    return None


def record_injected(
    identity: Optional[Dict[str, Any]] = None,
    *,
    session_id: str = "",
    row_id: Optional[int] = None,
    platform_message_id: Optional[str] = None,
    message_uid: Optional[str] = None,
    session_key: str = "",
) -> None:
    """Remember a verified injected row's session-scoped identity for scan_session()."""
    if isinstance(identity, dict):
        session_id = session_id or str(identity.get("session_id") or "")
        if row_id is None and identity.get("row_id") is not None:
            row_id = int(identity["row_id"])
        platform_message_id = platform_message_id or identity.get("platform_message_id")
        message_uid = message_uid or identity.get("message_uid")
        session_key = session_key or str(identity.get("session_key") or "")
    sid = str(session_id or "").strip()
    pmid = str(platform_message_id or "").strip() or None
    uid = str(message_uid or "").strip() or None
    rid = int(row_id) if row_id is not None and not isinstance(row_id, bool) else None
    if not sid or (rid is None and pmid is None and uid is None):
        return
    try:
        conn = connect()
        try:
            conn.execute(
                "INSERT OR IGNORE INTO injected_messages"
                " (session_id, row_id, platform_message_id, message_uid, session_key, injected_at)"
                " VALUES(?, ?, ?, ?, ?, ?)",
                (sid, rid, pmid, uid, str(session_key or ""), time.time()),
            )
            conn.commit()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001 - exclusion is best-effort, never block delivery
        logger.exception("pulse-lite: record_injected failed")


def _injected_identities(
    session_ids: Optional[set[str]] = None,
) -> set[tuple[str, str, Any]]:
    try:
        conn = connect()
        try:
            if session_ids:
                placeholders = ",".join("?" for _ in session_ids)
                rows = conn.execute(
                    "SELECT session_id, row_id, platform_message_id, message_uid"
                    f" FROM injected_messages WHERE session_id IN ({placeholders})",
                    tuple(sorted(session_ids)),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT session_id, row_id, platform_message_id, message_uid"
                    " FROM injected_messages"
                ).fetchall()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return set()
    identities: set[tuple[str, str, Any]] = set()
    for sid, rid, pmid, uid in rows:
        sid_str = str(sid or "")
        if not sid_str:
            continue
        if rid is not None:
            identities.add(("row", sid_str, int(rid)))
        if pmid:
            identities.add(("pmid", sid_str, str(pmid)))
        if uid:
            identities.add(("uid", sid_str, str(uid)))
    return identities


def _is_injected_message(
    message: Dict[str, Any],
    identities: set[tuple[str, str, Any]],
    *,
    session_id: str = "",
) -> bool:
    content = str(message.get("content") or "")
    if content.startswith(_GATEWAY_NUDGE_PREFIX):
        return True
    if _parse_pulse_lite_gateway_pmid(message.get("platform_message_id")) is not None:
        return True
    msg_sid = str(message.get("session_id") or session_id or "")
    if not msg_sid or not identities:
        return False
    msg_id = message.get("id")
    if isinstance(msg_id, int) and not isinstance(msg_id, bool):
        if ("row", msg_sid, msg_id) in identities:
            return True
    pmid = message.get("platform_message_id")
    if isinstance(pmid, str) and pmid and ("pmid", msg_sid, pmid) in identities:
        return True
    uid = message.get("message_uid")
    if isinstance(uid, str) and uid and ("uid", msg_sid, uid) in identities:
        return True
    return False


def _exclude_gateway_nudges(
    messages: List[Dict[str, Any]],
    injected_identities: Optional[set[tuple[str, str, Any]]] = None,
    *,
    session_id: str = "",
) -> List[Dict[str, Any]]:
    """Drop the nudge and assistant output until the next genuine user message."""
    if injected_identities is None:
        sids = {
            str(m["session_id"])
            for m in messages
            if isinstance(m, dict) and m.get("session_id")
        }
        if session_id:
            sids.add(session_id)
        injected_identities = _injected_identities(sids or None)
    kept: List[Dict[str, Any]] = []
    in_synthetic_turn = False
    for message in messages:
        role = message.get("role")
        if role == "user" and _is_injected_message(
            message, injected_identities, session_id=session_id
        ):
            in_synthetic_turn = True
            continue
        if role == "user":
            in_synthetic_turn = False
        if in_synthetic_turn and role == "assistant":
            continue
        kept.append(message)
    return kept


def _extract_text(response: Any) -> str:
    if response is None:
        return ""
    if isinstance(response, str):
        return response
    choices = response.get("choices") if isinstance(response, dict) else getattr(response, "choices", None)
    if not choices:
        for attribute in ("content", "text", "output_text"):
            value = getattr(response, attribute, None)
            if isinstance(value, str) and value.strip():
                return value
        return ""
    first = choices[0]
    message = first.get("message") if isinstance(first, dict) else getattr(first, "message", None)
    if message is None:
        value = first.get("text") if isinstance(first, dict) else getattr(first, "text", None)
        return value if isinstance(value, str) else ""
    content = message.get("content") if isinstance(message, dict) else getattr(message, "content", None)
    if isinstance(content, list):
        content = " ".join(
            str((p.get("text") if isinstance(p, dict) else getattr(p, "text", "")) or "")
            for p in content
        )
    return content if isinstance(content, str) else ""


def _parse_items(raw: str) -> tuple[List[Dict[str, Any]], bool]:
    """Parse the model's reply; (items, parsed). parsed=False keeps dirty for retry."""
    match = re.search(r"\{.*\}", raw, re.DOTALL)
    if not match:
        return [], False
    try:
        data = json.loads(match.group(0))
    except ValueError:
        return [], False
    found = data.get("items") if isinstance(data, dict) else None
    if not isinstance(found, list):
        return [], False
    items = []
    for entry in found[:MAX_ITEMS]:
        if not isinstance(entry, dict):
            continue
        kind = str(entry.get("kind") or "")
        text = str(entry.get("text") or "").strip()
        evidence = str(entry.get("evidence") or "").strip()
        if kind not in KINDS or not text or not evidence:
            continue
        due = entry.get("due")
        topic = str(entry.get("topic") or "").strip().lower()[:60]
        items.append({
            "kind": kind,
            "topic": topic,
            "text": text[:300],
            "evidence": evidence[:200],
            "due": str(due)[:16] if isinstance(due, str) and due else None,
            "explicit": 1 if entry.get("explicit") else 0,
        })
    return items, True


def _scan_state(conn: sqlite3.Connection, session_id: str) -> tuple[Optional[float], Optional[float]]:
    return conn.execute(
        "SELECT (SELECT ended_at FROM dirty WHERE session_id=?),"
        " (SELECT scanned_at FROM scans WHERE session_id=?)",
        (session_id, session_id),
    ).fetchone()


def _has_user_message(messages: List[Dict[str, Any]]) -> bool:
    return any(
        m.get("role") == "user" and bool(str(m.get("content") or "").strip())
        for m in messages
    )


def scan_session(
    session_id: str, *, transcript_chars: int = TRANSCRIPT_CHARS,
    expected_ended_at: Optional[float] = None,
) -> Dict[str, Any]:
    """Scan one session. Exactly one auxiliary LLM call. Returns a summary dict."""
    superseded = {"status": "superseded", "session_id": session_id}
    try:
        conn = connect()
        try:
            state = _scan_state(conn, session_id)
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        return {"status": "store_error", "session_id": session_id, "error": str(exc)[:200]}
    if expected_ended_at is not None and state[0] != expected_ended_at:
        return superseded
    messages, exported = export_messages(session_id)
    if not exported:
        return {"status": "export_error", "session_id": session_id,
                "detail": "transcript export failed; dirty row kept for retry"}
    messages = _exclude_gateway_nudges(messages, session_id=session_id)
    too_short = len(messages) < MIN_SCAN_MESSAGES or not _has_user_message(messages)
    items = []
    if not too_short:
        transcript = _transcript(messages, transcript_chars)
        prompt = PROMPT + f"\n<<<chat XXXXX\n{transcript}\nchat XXXXX>>>\n"
        try:
            from agent.auxiliary_client import call_llm  # type: ignore
            response = call_llm(task="compression", messages=[{"role": "user", "content": prompt}])
        except Exception as exc:  # noqa: BLE001
            return {"status": "llm_error", "session_id": session_id, "error": str(exc)[:200]}
        items, parsed = _parse_items(_extract_text(response))
        if not parsed:
            return {"status": "parse_error", "session_id": session_id, "messages": len(messages),
                    "detail": "model reply had no usable JSON; dirty row kept for retry"}
    try:
        conn = connect()
        try:
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                if _scan_state(conn, session_id) != state:
                    return superseded
                now = time.time()
                for item in items:
                    conn.execute(
                        "INSERT INTO items(kind, topic, text, evidence, due, explicit, session_id, created_at)"
                        " VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                        (item["kind"], item.get("topic", ""), item["text"], item["evidence"],
                         item["due"], item["explicit"], session_id, now),
                    )
                if not too_short:
                    scan_version = max(now, (state[1] or 0) + 0.000001)
                    conn.execute(
                        "INSERT OR REPLACE INTO scans(session_id, scanned_at, items_found) VALUES(?, ?, ?)",
                        (session_id, scan_version, len(items)),
                    )
                conn.execute("DELETE FROM dirty WHERE session_id=?", (session_id,))
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        return {"status": "store_error", "session_id": session_id, "error": str(exc)[:200]}
    if too_short:
        return {"status": "too_short", "session_id": session_id, "messages": len(messages)}
    return {"status": "ok", "session_id": session_id, "messages": len(messages), "items": items}


def injection_allowed() -> bool:
    """Whether this profile's config lets the plugin inject into the home chat.

    Mirrors the host check (`plugins.entries.pulse-lite.allow_gateway_injection`);
    without it `inject_message` is silently refused and every pass falls back.
    """
    try:
        import yaml  # type: ignore
        cfg = yaml.safe_load((home() / "config.yaml").read_text(encoding="utf-8")) or {}
        entry = ((cfg.get("plugins") or {}).get("entries") or {}).get("pulse-lite") or {}
        return entry.get("allow_gateway_injection") is True
    except Exception:  # noqa: BLE001 - diagnostics must never break status
        return False


def _relay_url_usable(relay_url: str) -> bool:
    """Whether a relay URL may carry the install key: https anywhere, http loopback only
    (the connector's rule)."""
    try:
        from urllib.parse import urlsplit

        parts = urlsplit(str(relay_url or "").strip())
    except Exception:  # noqa: BLE001
        return False
    host = parts.hostname or ""
    if not host:
        return False
    return parts.scheme == "https" or (
        parts.scheme == "http" and host in {"127.0.0.1", "localhost", "::1"}
    )


def _push_relay_settings() -> tuple:
    """Effective mobile-push (relay_url, install_key) for *this* profile, resolved the
    way the push plugins resolve it: `platforms.push` in config.yaml first, then the
    process environment / profile `.env`, then the app pairing stored at
    `plugin-data/hermes-mobile-push/pairing.json`. Values stay inside this process;
    callers only learn whether the pair is complete."""
    url = key = ""
    try:
        import yaml  # type: ignore

        cfg = yaml.safe_load((home() / "config.yaml").read_text(encoding="utf-8")) or {}
        push_cfg = (cfg.get("platforms") or {}).get("push") or {}
        url = str(push_cfg.get("relay_url") or "").strip()
        key = str(push_cfg.get("install_key") or "").strip()
    except Exception:  # noqa: BLE001 - diagnostics must never break status
        pass
    if not url or not key:
        env_values = {}
        try:
            for line in (home() / ".env").read_text(encoding="utf-8", errors="ignore").splitlines():
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    name, value = line.split("=", 1)
                    env_values[name.strip()] = value.strip().strip('"').strip("'")
        except Exception:  # noqa: BLE001
            env_values = {}
        url = url or os.environ.get("HERMES_MOBILE_PUSH_RELAY_URL") or env_values.get(
            "HERMES_MOBILE_PUSH_RELAY_URL", "")
        key = key or os.environ.get("HERMES_MOBILE_PUSH_INSTALL_KEY") or env_values.get(
            "HERMES_MOBILE_PUSH_INSTALL_KEY", "")
    if not url or not key:
        try:
            pairing_path = home() / "plugin-data" / "hermes-mobile-push" / "pairing.json"
            stored = json.loads(pairing_path.read_text(encoding="utf-8")) or {}
            url = url or str(stored.get("relay_url") or "").strip()
            key = key or str(stored.get("install_key") or "").strip()
        except Exception:  # noqa: BLE001 - no pairing file is the common case
            pass
    return url, key


def push_configured() -> bool:
    """Whether mobile push can send for *this* profile: a usable relay URL and an
    install key from any of the connector's sources (config, environment/`.env`,
    or the app pairing). Presence only; values never leave this process."""
    url, key = _push_relay_settings()
    return bool(key) and _relay_url_usable(url)


def status(*, permission_allowed: Optional[bool] = None) -> Dict[str, Any]:
    allowed = injection_allowed() if permission_allowed is None else permission_allowed
    try:
        conn = connect()
        try:
            dirty = conn.execute("SELECT COUNT(*) FROM dirty").fetchone()[0]
            open_items = conn.execute("SELECT COUNT(*) FROM items WHERE status='open'").fetchone()[0]
            scans = conn.execute("SELECT COUNT(*) FROM scans").fetchone()[0]
            home_row = conn.execute(
                "SELECT session_key, set_at FROM home LIMIT 1").fetchone()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return {"dirty": 0, "open_items": 0, "scans": 0, "home": None,
                "injection_allowed": allowed, "push_configured": push_configured()}
    return {"dirty": dirty, "open_items": open_items, "scans": scans,
            "home": {"session_key": home_row[0][:12] + "…", "set_at": home_row[1]} if home_row else None,
            "injection_allowed": allowed, "push_configured": push_configured()}


def set_home(session_key: str) -> Dict[str, Any]:
    if not session_key:
        return {"status": "no_key"}
    try:
        conn = connect()
        try:
            conn.execute("DELETE FROM home")
            conn.execute("INSERT INTO home(session_key, set_at) VALUES(?, ?)",
                         (session_key, time.time()))
            conn.commit()
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        return {"status": "store_error", "error": str(exc)[:200]}
    return {"status": "ok", "session_key": session_key[:12] + "…"}


def get_home() -> Optional[str]:
    try:
        conn = connect()
        try:
            row = conn.execute("SELECT session_key FROM home LIMIT 1").fetchone()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return None
    return str(row[0]) if row and row[0] else None


def build_digest(
    limit: int = 8,
    *,
    organic: bool = True,
    min_score: int = 7,
    serendipity_enabled: bool = True,
    vault_path: Optional[str] = None,
    vault_include_paths: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Compose an organic nudge via the decision gate (or plain fallback if organic=False)."""
    if organic:
        from . import serendipity
        now_dt = _chicago_now()
        try:
            conn = connect()
            try:
                result = serendipity.choose_and_compose(
                    conn, home(), _iter_recent_items(), now_dt,
                    open_item_limit=max(limit, 8),
                    min_score=min_score,
                    serendipity_enabled=serendipity_enabled,
                    vault_path=vault_path,
                    vault_include_paths=vault_include_paths,
                )
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001
            result = {"status": "gate_error", "detail": str(exc)[:200]}
        if result.get("status") == "ok":
            return {
                "status": "ok",
                "count": len(result.get("item_ids") or []) or 1,
                "text": result["text"],
                "item_ids": result.get("item_ids") or [],
                "signal_key": result.get("signal_key") or "",
                "score": result.get("score"),
                "reason": result.get("reason") or "",
            }
        if result.get("status") in ("gated_silent", "empty"):
            return {
                "status": result["status"],
                "text": "",
                "detail": result.get("detail") or "nothing worth interrupting for",
                "score": result.get("score"),
                "reason": result.get("reason") or "",
            }
        return {"status": "empty", "text": "",
                "detail": result.get("detail") or "decision gate unavailable"}

    items = recent_items(limit=max(limit, 8))
    if not items:
        return {"status": "empty", "text": ""}
    lines = [f"Pulse-lite: {len(items)} open follow-up{'s' if len(items) != 1 else ''} —"]
    for i, item in enumerate(items[:limit], 1):
        line = f"{i}. [{item['kind']}] {item['text']}"
        if item.get("due"):
            line += f" (due {item['due']})"
        lines.append(line)
    lines.append("Say the word and I'll dig any of these back up.")
    return {"status": "ok", "count": len(items[:limit]),
            "text": "\n".join(lines), "item_ids": [i["id"] for i in items[:limit]]}


def recent_items(limit: int = 20, status: str = "open", offset: int = 0,
                 before_id: Optional[int] = None) -> List[Dict[str, Any]]:
    """Newest items; status one of open/delivered/done/cancelled/all (default open).

    `before_id` pages by keyset (id < before_id) instead of OFFSET, so rows
    inserted/closed between page reads cannot shift the window."""
    conditions: List[str] = []
    param_list: List[Any] = []
    if status != "all":
        if status not in ("open", "delivered", "done", "cancelled"):
            status = "open"
        conditions.append("status=?")
        param_list.append(status)
    if before_id is not None:
        conditions.append("id < ?")
        param_list.append(before_id)
    where = (" WHERE " + " AND ".join(conditions)) if conditions else ""
    params: Any = tuple(param_list)
    try:
        conn = connect()
        try:
            rows = conn.execute(
                "SELECT id, kind, topic, text, evidence, due, explicit, session_id,"
                " created_at, status, snooze_until"
                f" FROM items{where} ORDER BY id DESC LIMIT ? OFFSET ?",
                (*params, limit, max(0, offset)),
            ).fetchall()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return []
    return [
        {"id": r[0], "kind": r[1], "topic": r[2], "text": r[3], "evidence": r[4],
         "due": r[5], "explicit": bool(r[6]), "session_id": r[7],
         "created_at": r[8], "status": r[9], "snooze_until": r[10]}
        for r in rows
    ]


def recent_distinct_items(limit: int = 8, status: str = "open") -> List[Dict[str, Any]]:
    """Return the newest eligible items, keeping one per named topic."""
    if limit <= 0:
        return []
    from . import serendipity
    try:
        conn = connect()
    except Exception:  # noqa: BLE001
        return []
    try:
        selector = serendipity.OpenItemSelector(conn, _chicago_now())
    finally:
        conn.close()
    return list(selector.select(_iter_recent_items(status), limit))


def _iter_recent_items(status: str = "open"):
    """Page newest-first by item ID so writes cannot shift the next page."""
    batch_size = 64
    cursor: Optional[int] = None
    while True:
        batch = recent_items(limit=batch_size, status=status, before_id=cursor)
        yield from batch
        if len(batch) < batch_size:
            return
        cursor = batch[-1]["id"]


def mark_delivered(item_ids: List[int]) -> None:
    if not item_ids:
        return
    try:
        conn = connect()
        try:
            _update_nudged_items(conn, item_ids, home=True)
            conn.commit()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        logger.exception("pulse-lite: mark_delivered failed")


def _update_nudged_items(conn: sqlite3.Connection, item_ids: List[int], *, home: bool) -> None:
    update = (
        "UPDATE items SET status='delivered', last_nudged_at=? WHERE id=? AND status='open'"
        if home else "UPDATE items SET last_nudged_at=? WHERE id=?"
    )
    now = time.time()
    conn.executemany(update, [(now, item_id) for item_id in item_ids])


def close_item(item_id: int, status: str = "done") -> Dict[str, Any]:
    if status not in ("done", "cancelled"):
        return {"status": "bad_status"}
    try:
        conn = connect()
        try:
            row = conn.execute(
                "SELECT kind, topic FROM items WHERE id=?", (item_id,)
            ).fetchone()
            cur = conn.execute(
                "UPDATE items SET status=? WHERE id=? AND status IN ('open','delivered')",
                (status, item_id),
            )
            changed = cur.rowcount
            if changed and row:
                from . import serendipity
                serendipity.record_feedback(
                    conn, vote=status, item_id=item_id,
                    topic=str(row[1] or ""), kind=str(row[0] or ""),
                )
            conn.commit()
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        return {"status": "store_error", "error": str(exc)[:200]}
    return {"status": "ok" if changed else "not_found", "id": item_id}


def snooze_item(item_id: int, days: int = 3) -> Dict[str, Any]:
    until = time.time() + max(1, days) * 86400
    try:
        conn = connect()
        try:
            row = conn.execute(
                "SELECT kind, topic FROM items WHERE id=?", (item_id,)
            ).fetchone()
            cur = conn.execute(
                "UPDATE items SET snooze_until=? WHERE id=? AND status IN ('open','delivered')",
                (until, item_id),
            )
            changed = cur.rowcount
            if changed and row:
                from . import serendipity
                serendipity.record_feedback(
                    conn, vote="snooze", item_id=item_id,
                    topic=str(row[1] or ""), kind=str(row[0] or ""),
                )
            conn.commit()
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        return {"status": "store_error", "error": str(exc)[:200]}
    return {"status": "ok" if changed else "not_found", "id": item_id, "days": days}


def record_vote(vote: str, topic: str = "", item_id: Optional[int] = None) -> Dict[str, Any]:
    if vote not in ("liked", "meh"):
        return {"status": "bad_vote"}
    try:
        conn = connect()
        try:
            from . import serendipity
            serendipity.record_feedback(conn, vote=vote, item_id=item_id, topic=topic)
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        return {"status": "store_error", "error": str(exc)[:200]}
    return {"status": "ok", "vote": vote, "topic": topic}


# ── Step 2c: the tick (scan + gates + inject attempt) ─────────────────────────

MAX_SCAN_PER_TICK = 3
MAX_NUDGES_PER_DAY = 5
QUIET_START_HOUR = 22  # America/Chicago: nothing goes out 22:00–07:00
QUIET_END_HOUR = 7
TIMEZONE = "America/Chicago"


def _chicago_now():
    try:
        from zoneinfo import ZoneInfo
        from datetime import datetime
        return datetime.now(ZoneInfo(TIMEZONE))
    except Exception:  # noqa: BLE001
        from datetime import datetime
        return datetime.now()


def _ensure_nudges_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        "CREATE TABLE IF NOT EXISTS nudges("
        " day TEXT PRIMARY KEY, count INTEGER NOT NULL DEFAULT 0)"
    )


def _nudges_today(conn: sqlite3.Connection, key: str) -> int:
    row = conn.execute("SELECT count FROM nudges WHERE day=?", (key,)).fetchone()
    return int(row[0]) if row else 0


def _reserve_nudge(conn: sqlite3.Connection, key: str, cap: int) -> bool:
    if cap <= 0:
        return False
    return conn.execute(
        "INSERT INTO nudges(day, count) VALUES(?, 1)"
        " ON CONFLICT(day) DO UPDATE SET count = count + 1 WHERE count < ?",
        (key, cap),
    ).rowcount == 1


def _release_nudge(conn: sqlite3.Connection, key: str) -> None:
    conn.execute("UPDATE nudges SET count = count - 1 WHERE day=?", (key,))
    conn.execute("DELETE FROM nudges WHERE day=? AND count=0", (key,))


def _record_dispatch(conn: sqlite3.Connection, digest: Dict[str, Any], *, home: bool) -> None:
    from . import serendipity

    serendipity.mark_signal_seen(conn, digest.get("signal_key") or "")
    _update_nudged_items(conn, digest.get("item_ids") or [], home=home)


def _prune(conn: sqlite3.Connection, now: float) -> None:
    """Retention sweep (runs inside tick): scans 30d, dirty rows 14d,
    closed items 90d, nudge counters 90d. Best effort, never raises."""
    try:
        conn.execute("DELETE FROM scans WHERE scanned_at < ?", (now - 30 * 86400,))
        conn.execute("DELETE FROM dirty WHERE ended_at < ?", (now - 14 * 86400,))
        conn.execute("DELETE FROM items WHERE status IN ('done','cancelled')"
                     " AND created_at < ?", (now - 90 * 86400,))
        cutoff = time.strftime("%Y-%m-%d", time.gmtime(now - 90 * 86400))
        conn.execute("DELETE FROM nudges WHERE substr(day, 1, 10) < ?", (cutoff,))
        conn.execute(
            "DELETE FROM jitter_targets WHERE day < ?",
            (time.strftime("%Y-%m-%d", time.gmtime(now - 7 * 86400)),),
        )
        conn.commit()
    except Exception:  # noqa: BLE001
        logger.exception("pulse-lite: prune failed")


def _ensure_jitter_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        "CREATE TABLE IF NOT EXISTS jitter_targets("
        " day TEXT PRIMARY KEY, target_ts REAL NOT NULL)"
    )


def _get_or_set_jitter_target(conn: sqlite3.Connection, now_dt: Any, max_nudges: int = MAX_NUDGES_PER_DAY) -> float:
    day = now_dt.strftime("%Y-%m-%d")
    row = conn.execute("SELECT target_ts FROM jitter_targets WHERE day=?", (day,)).fetchone()
    if row:
        return float(row[0])
    start_dt = now_dt.replace(hour=8, minute=30, second=0, microsecond=0)
    end_dt = now_dt.replace(hour=20, minute=30, second=0, microsecond=0)
    low = max(now_dt.timestamp(), start_dt.timestamp())
    # If multiple nudges/day are allowed, pick the first window within 20-120m so later ones have room.
    high = min(end_dt.timestamp(), low + 120 * 60) if max_nudges > 1 else end_dt.timestamp()
    target = low if low >= high else random.uniform(low, high)
    conn.execute(
        "INSERT OR REPLACE INTO jitter_targets(day, target_ts) VALUES(?, ?)",
        (day, target),
    )
    conn.commit()
    return target


def _bump_jitter_target(conn: sqlite3.Connection, now_dt: Any) -> None:
    day = now_dt.strftime("%Y-%m-%d")
    end_ts = now_dt.replace(hour=20, minute=30, second=0, microsecond=0).timestamp()
    nxt = min(end_ts + 60, time.time() + random.randint(60, 150) * 60)
    conn.execute(
        "INSERT OR REPLACE INTO jitter_targets(day, target_ts) VALUES(?, ?)",
        (day, nxt),
    )


def tick(
    scan_limit: int = MAX_SCAN_PER_TICK,
    inject: Any = None,
    *,
    min_score: int = 7,
    allow_bot_chat_fallback: bool = True,
    max_nudges: int = MAX_NUDGES_PER_DAY,
    serendipity_enabled: bool = True,
    vault_path: Optional[str] = None,
    vault_include_paths: Optional[List[str]] = None,
    spontaneous_jitter: bool = True,
    push_send: Any = None,
) -> Dict[str, Any]:
    """One scheduled pass: scan dirty sessions, gate via serendipity/Jev, attempt inject.

    Dirty sessions are scanned even when today's delivery cap is already spent
    so the queue never backs up. Delivery is gated by quiet hours, daily cap,
    spontaneous random-time window, and the decision gate's min_score threshold.

    When the home chat has no live session, an optional ``push_send`` callable
    (text -> bool) delivers the digest straight to the phone through the Hermes
    `push` platform and the pass returns ``pushed`` — tried before the Bot Chat
    fallback so exactly one fallback channel fires. ``push_send=None`` (dry-run
    CLI passes) never sends anywhere.
    """
    now = _chicago_now()
    day = now.strftime("%Y-%m-%d")
    fb_key = day + ":fb"
    if now.hour >= QUIET_START_HOUR or now.hour < QUIET_END_HOUR:
        return {"status": "quiet", "detail": "quiet hours (22:00-07:00 America/Chicago)"}
    try:
        conn = connect()
        try:
            _prune(conn, time.time())
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        return {"status": "error", "detail": f"store: {exc}"[:200]}
    scanned: List[Dict[str, Any]] = []
    for row in dirty_list(limit=max(1, min(scan_limit, MAX_SCAN_PER_TICK))):
        try:
            scanned.append(scan_session(
                str(row["session_id"]), expected_ended_at=row["ended_at"],
            ))
        except Exception as exc:  # noqa: BLE001
            logger.exception("pulse-lite: tick scan failed")
            scanned.append({"status": "error", "session_id": row["session_id"],
                            "error": str(exc)[:200]})
    try:
        conn = connect()
        try:
            if _nudges_today(conn, day) >= max_nudges:
                return {"status": "capped", "detail": f"already nudged {max_nudges}x today ({day})",
                        "scanned": scanned}
            if spontaneous_jitter:
                target_ts = _get_or_set_jitter_target(conn, now, max_nudges=max_nudges)
                if time.time() < target_ts:
                    hhmm = time.strftime("%H:%M", time.localtime(target_ts))
                    return {
                        "status": "empty",
                        "detail": f"waiting for spontaneous window ({hhmm})",
                        "scanned": scanned,
                    }
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        return {"status": "error", "detail": f"store: {exc}"[:200], "scanned": scanned}
    digest = build_digest(
        organic=True, min_score=min_score, serendipity_enabled=serendipity_enabled,
        vault_path=vault_path,
        vault_include_paths=vault_include_paths,
    )
    if digest.get("status") in ("empty", "gated_silent"):
        if spontaneous_jitter and digest.get("status") == "gated_silent":
            try:
                conn = connect()
                try:
                    _bump_jitter_target(conn, now)
                    conn.commit()
                finally:
                    conn.close()
            except Exception:  # noqa: BLE001
                pass
        return {
            "status": "empty",
            "detail": digest.get("detail") or "nothing worth interrupting for",
            "score": digest.get("score"),
            "reason": digest.get("reason") or "",
            "scanned": scanned,
        }
    if digest.get("status") != "ok":
        return {"status": "empty", "detail": "no approved nudge", "scanned": scanned}
    report_digest = {"digest": digest["text"]} if allow_bot_chat_fallback else {}
    home_key = get_home()
    if not home_key:
        return {"status": "no_home",
                "detail": "run /pulselite home in the chat first",
                "scanned": scanned, **report_digest}
    if inject is None and allow_bot_chat_fallback:
        return {"status": "no_injector", "digest": digest["text"],
                "score": digest.get("score"), "scanned": scanned}
    if inject is None:
        return {"status": "deferred", "detail": "home injection unavailable", "scanned": scanned}
    try:
        conn = connect()
        try:
            with conn:
                reserved = _reserve_nudge(conn, day, max_nudges)
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        return {"status": "error", "detail": f"store: {exc}"[:200], "scanned": scanned}
    if not reserved:
        return {"status": "capped", "detail": f"daily home cap reached ({day})",
                "scanned": scanned}
    try:
        injection_outcome = inject(digest["text"])
        accepted = bool(injection_outcome)
    except Exception as exc:  # noqa: BLE001
        # An exception leaves the injector's outcome unknown. Keep the slot spent.
        logger.exception("pulse-lite: tick inject failed")
        return {"status": "error", "detail": str(exc)[:200],
                "scanned": scanned}
    if injection_outcome is InjectionOutcome.UNVERIFIED:
        # An accepted injection may still land. Keep the reservation and avoid
        # sending a second copy without evidence of rejection.
        return {"status": "deferred", "detail": INJECTION_UNVERIFIED_DETAIL,
                "score": digest.get("score"), "reason": digest.get("reason") or "",
                "candidate_count": digest.get("candidate_count") or 0,
                "message": digest.get("text") or "", "candidate": digest.get("candidate") or "",
                "scanned": scanned}
    if not accepted:
        try:
            conn = connect()
            try:
                with conn:
                    _release_nudge(conn, day)
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001
            logger.exception("pulse-lite: release home nudge slot failed")
            return {"status": "error", "detail": f"store: {exc}"[:200], "scanned": scanned}
        if push_send is not None:
            # Phone fallback first: reserve the fallback slot before sending so
            # the daily cap holds even if the push hangs or fails.
            try:
                conn = connect()
                try:
                    with conn:
                        fb_reserved = _reserve_nudge(conn, fb_key, max_nudges)
                finally:
                    conn.close()
            except Exception as exc:  # noqa: BLE001
                logger.exception("pulse-lite: reserve push fallback slot failed")
                return {"status": "error", "detail": f"store: {exc}"[:200], "scanned": scanned}
            if not fb_reserved:
                return {"status": "capped", "detail": f"daily fallback cap reached ({day})",
                        "scanned": scanned}
            try:
                pushed = bool(push_send(digest["text"]))
            except Exception:  # noqa: BLE001 - a failed push falls through to Bot Chat/deferred
                logger.exception("pulse-lite: push fallback send failed")
                pushed = False
            if pushed:
                try:
                    conn = connect()
                    try:
                        with conn:
                            _record_dispatch(conn, digest, home=False)
                            if spontaneous_jitter:
                                _bump_jitter_target(conn, now)
                    finally:
                        conn.close()
                except Exception:  # noqa: BLE001 - the push already went out; sent is sent
                    logger.exception("pulse-lite: record push nudge failed")
                return {"status": "pushed", "count": digest["count"],
                        "item_ids": digest.get("item_ids") or [],
                        "score": digest.get("score"), "scanned": scanned}
            try:
                conn = connect()
                try:
                    with conn:
                        _release_nudge(conn, fb_key)
                finally:
                    conn.close()
            except Exception:  # noqa: BLE001
                logger.exception("pulse-lite: release push fallback slot failed")
                return {"status": "error", "detail": "store: release push slot failed",
                        "scanned": scanned}
        denied = injection_outcome is InjectionOutcome.PERMISSION_DENIED
        permission_diagnostic = {"injection_allowed": False} if denied else {}
        if not allow_bot_chat_fallback:
            return {
                "status": "deferred",
                "detail": INJECTION_PERMISSION_DETAIL if denied else "home injection unavailable",
                "scanned": scanned, **permission_diagnostic,
            }
        try:
            conn = connect()
            try:
                with conn:
                    if not _reserve_nudge(conn, fb_key, max_nudges):
                        return {"status": "capped", "detail": f"daily fallback cap reached ({day})",
                                "scanned": scanned}
                    _record_dispatch(conn, digest, home=False)
                    if spontaneous_jitter:
                        _bump_jitter_target(conn, now)
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001
            logger.exception("pulse-lite: record fallback nudge failed")
            return {"status": "error", "detail": f"store: {exc}"[:200], "scanned": scanned}
        return {
            "status": "not_live",
            "detail": (
                f"{INJECTION_PERMISSION_DETAIL} Deliver the digest on the fallback channel."
                if denied else "home chat has no live session; deliver the digest on the fallback channel"
            ),
            "digest": digest["text"], "item_ids": digest.get("item_ids") or [],
            "score": digest.get("score"), "scanned": scanned, **permission_diagnostic,
        }
    try:
        conn = connect()
        try:
            with conn:
                _record_dispatch(conn, digest, home=True)
                if spontaneous_jitter:
                    _bump_jitter_target(conn, now)
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        logger.exception("pulse-lite: record nudge failed")
    return {"status": "delivered", "count": digest["count"],
            "item_ids": digest.get("item_ids") or [],
            "score": digest.get("score"), "scanned": scanned, **report_digest}

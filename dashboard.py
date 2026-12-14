#!/usr/bin/env python3
"""pulse-lite dashboard: see (and steer) what the plugin is doing.

Serves a small page (stdlib only) aggregating every profile's pulse-lite
database: tick outcomes, silence reasons, gate scores, delivery caps, the
send window, scans, and open threads with their planned moves. Threads can
be acted on from the page (Done / Stop / Snooze / Meh / Liked) and ticks
labelled with verdicts. Actions run the *deployed* plugin's own functions for
that profile, so status transitions and feedback rows stay single-owned by
the plugin.

Usage:
    python3 dashboard.py [--host 127.0.0.1] [--port 8799] [--home DIR]
    python3 dashboard.py --snapshot out.html   # static page with embedded data

Reads use read-only sqlite connections; only explicit actions write. --home
defaults to $HERMES_HOME, then ../.hermes next to this repo (the usual
deployment layout), then ~/.hermes. The page itself is web/dashboard.html.
"""
from __future__ import annotations

import argparse
import importlib
import importlib.util
import json
import os
import re
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parent
PAGE_PATH = ROOT / "web" / "dashboard.html"
EVENTS_WINDOWS = (24, 24 * 7, 24 * 30)
RECENT_EVENTS = 120
OPEN_THREADS = 100
SENT_MOVES = 5
CLOSED_THREADS = 20
FEED_DAYS = 14
FEED_ITEMS = 60
MAX_BODY = 16384


# ── plugin loading ────────────────────────────────────────────────────────────

_PLUGIN_CACHE: Dict[str, ModuleType] = {}
_PLUGIN_LOCK = threading.Lock()


def load_plugin(plugin_dir: Path) -> ModuleType:
    """Import a pulse-lite plugin copy as its own package (cached per path),
    with `core.threads` and `core.ledger` loaded."""
    init_py = plugin_dir / "__init__.py"
    if not init_py.is_file():
        raise FileNotFoundError(f"plugin package not found at {plugin_dir}")
    key = str(plugin_dir.resolve())
    with _PLUGIN_LOCK:
        cached = _PLUGIN_CACHE.get(key)
        if cached is not None:
            return cached
        name = "_pulse_dash_" + re.sub(r"[^a-zA-Z0-9_]", "_", key)
        spec = importlib.util.spec_from_file_location(
            name, init_py, submodule_search_locations=[str(plugin_dir)])
        if spec is None or spec.loader is None:
            raise ImportError(f"cannot load pulse-lite package from {plugin_dir}")
        package = importlib.util.module_from_spec(spec)
        sys.modules[name] = package
        spec.loader.exec_module(package)
        for module in ("core.threads", "core.ledger"):
            importlib.import_module(f"{name}.{module}")
        _PLUGIN_CACHE[key] = package
        return package


def profile_plugin(db_path: Path) -> ModuleType:
    """The deployed plugin copy that owns *db_path* (`<home>/pulse-lite/pulse-lite.db`)."""
    return load_plugin(db_path.parent.parent / "plugins" / "pulse-lite")


# The read model below shares the plugin's semantics (delivery states, verdict
# eligibility, aggregation, settings parsing, day keys, caps) from this repo's
# own copy.
_CORE = load_plugin(ROOT).__name__ + ".core."
ledger, config, clock, pacing, paths, threads = (
    importlib.import_module(_CORE + module)
    for module in ("ledger", "config", "clock", "pacing", "paths", "threads"))


# ── read model ────────────────────────────────────────────────────────────────

def default_home() -> Path:
    env = os.environ.get("HERMES_HOME")
    if env:
        return Path(env)
    sibling = ROOT.parent / ".hermes"
    return sibling if sibling.is_dir() else Path.home() / ".hermes"


def discover_dbs(home: Path) -> List[tuple]:
    """(profile_name, db_path) pairs: the root profile plus each profiles/*."""
    found = []
    root_db = home / "pulse-lite" / "pulse-lite.db"
    if root_db.is_file():
        found.append(("default", root_db))
    profiles_dir = home / "profiles"
    if profiles_dir.is_dir():
        for child in sorted(profiles_dir.iterdir()):
            db = child / "pulse-lite" / "pulse-lite.db"
            if child.is_dir() and db.is_file():
                found.append((child.name, db))
    return found


class _Reader:
    """Read-only queries that tolerate databases from older plugin versions."""

    def __init__(self, conn: sqlite3.Connection):
        self.conn = conn
        self.tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}

    def has(self, table: str) -> bool:
        return table in self.tables

    def column(self, table: str, name: str, fallback: str) -> str:
        """*name* when the table has it, else a literal *fallback* expression."""
        cols = {r[1] for r in self.conn.execute(f"PRAGMA table_info({table})")}
        return name if name in cols else fallback

    def rows(self, sql: str, params: tuple = ()) -> List[tuple]:
        return self.conn.execute(sql, params).fetchall()

    def scalar(self, sql: str, params: tuple = ()) -> Any:
        row = self.conn.execute(sql, params).fetchone()
        return row[0] if row else None


def _queue_and_scans(db: _Reader, out: dict) -> None:
    if db.has("dirty"):
        out["dirty_count"] = db.scalar("SELECT COUNT(*) FROM dirty")
        # The order the scanner drains the queue in: never-failed sessions
        # first, then oldest first (a failed scan backs off until retry_at).
        attempts = db.column("dirty", "attempts", "0")
        retry_at = db.column("dirty", "retry_at", "0")
        out["dirty_recent"] = [
            {"session_id": sid, "ended_at": ended, "attempts": tries, "retry_at": retry or None}
            for sid, ended, tries, retry in db.rows(
                f"SELECT session_id, ended_at, {attempts}, {retry_at} FROM dirty"
                # (a literal fallback would be read as a column position)
                f" ORDER BY {'attempts, ' if attempts == 'attempts' else ''}ended_at LIMIT 8")]
    if db.has("scans"):
        out["scans_total"] = db.scalar("SELECT COUNT(*) FROM scans")
        out["scans_recent"] = [
            {"session_id": sid, "scanned_at": at, "threads_changed": found}
            for sid, at, found in db.rows(
                "SELECT session_id, scanned_at, items_found FROM scans ORDER BY scanned_at DESC LIMIT 8")]
    if db.has("home"):
        row = db.rows("SELECT session_key, set_at FROM home ORDER BY set_at DESC LIMIT 1")
        if row:
            out["home_set"], out["home_set_at"] = True, row[0][1]
            out["home_key"] = str(row[0][0] or "")


def _date(ts: Any) -> Optional[str]:
    return clock.day_key(clock.from_ts(float(ts))) if ts else None


def _move_rows(db: _Reader, thread_ids: List[int]) -> Dict[int, Dict[str, List[dict]]]:
    """Planned moves (by window) and the newest sent ones, per thread."""
    out: Dict[int, Dict[str, List[dict]]] = {t: {"planned": [], "sent": []} for t in thread_ids}
    if not thread_ids or not db.has("moves"):
        return out
    rows = db.rows(
        "SELECT id, thread_id, kind, brief, why, not_before, expires, state,"
        " sent_at, outcome FROM moves WHERE state IN ('planned', 'sent')"
        f" AND thread_id IN ({','.join('?' * len(thread_ids))})"
        " ORDER BY CASE state WHEN 'sent' THEN -sent_at ELSE not_before END, id",
        tuple(thread_ids))
    for mid, tid, kind, brief, why, nb, exp, state, sent, outcome in rows:
        moves = out[tid][state]
        if state == "sent" and len(moves) >= SENT_MOVES:
            continue
        move = {"id": mid, "kind": kind, "brief": brief, "why": why,
                "not_before": _date(nb), "expires": _date(exp)}
        if state == "sent":
            move.update(sent=_date(sent), outcome=outcome)
        moves.append(move)
    return out


def _threads(db: _Reader, out: dict) -> None:
    """Open threads (active first, then dormant; most recently discussed
    first) with their moves and latest vote, and the move a tick would
    consider first right now."""
    if not db.has("threads"):
        return
    out["threads_by_status"] = dict(db.rows("SELECT status, COUNT(*) FROM threads GROUP BY status"))
    if db.has("moves"):
        out["moves_by_kind"] = dict(db.rows(
            "SELECT kind, COUNT(*) FROM moves WHERE state='planned' GROUP BY kind"))
    title_col = db.column("threads", "title", "''")
    steps_col = db.column("threads", "steps", "'[]'")
    rows = db.rows(
        "SELECT id, situation, known, unknown, horizon, review_at, status, snooze_until,"
        f" created_at, touched_at, last_nudged_at, {title_col}, {steps_col} FROM threads WHERE status != 'closed'"
        " ORDER BY status = 'active' DESC, touched_at DESC, id DESC LIMIT ?", (OPEN_THREADS,))
    moves = _move_rows(db, [r[0] for r in rows])
    # Latest vote per thread, so the page shows the effect of Meh/Liked/Snooze
    # (which leave a thread open).
    votes: Dict[int, dict] = {}
    if db.has("feedback") and db.column("feedback", "thread_id", "") == "thread_id":
        for tid, vote in db.rows("SELECT thread_id, vote FROM feedback"
                                 " WHERE thread_id IS NOT NULL ORDER BY id"):
            votes[int(tid)] = {"vote": str(vote)}
    now = time.time()
    out["threads"] = [
        {"id": tid, "title": title, "steps": json.loads(steps or "[]"),
         "situation": situation, "known": json.loads(known or "[]"),
         "unknown": json.loads(unknown or "[]"), "horizon": horizon, "status": status,
         "review_at": _date(review_at), "snooze_until": snooze if snooze and snooze > now else None,
         "created_at": created, "touched_at": touched, "last_nudged_at": nudged,
         **moves[tid], "feedback": votes.get(tid)}
        for (tid, situation, known, unknown, horizon, review_at, status, snooze,
             created, touched, nudged, title, steps) in rows
    ]
    if db.has("moves"):
        due = threads.due_moves(db.conn, now, clock.day_start(clock.now()))
        out["due_moves"] = len(due)
        out["next_move"] = {key: due[0][key] for key in (
            "thread_id", "move_id", "kind", "brief", "why", "expires",
            "situation")} if due else None


def _closed_threads(db: _Reader, out: dict) -> None:
    """The most recently closed threads (the Goals tab's "cleared" list)."""
    if not db.has("threads"):
        return
    title_col = db.column("threads", "title", "''")
    out["closed_threads"] = [
        {"id": tid, "title": title, "situation": situation, "known": json.loads(known or "[]"),
         "closed_reason": reason or "", "closed_at": closed_at}
        for tid, title, situation, known, reason, closed_at in db.rows(
            f"SELECT id, {title_col}, situation, known, closed_reason, updated_at FROM threads"
            " WHERE status = 'closed' ORDER BY updated_at DESC, id DESC LIMIT ?",
            (CLOSED_THREADS,))]


def _feed(db: _Reader, out: dict) -> None:
    """Messages that reached the user in the last FEED_DAYS, newest first.

    Only events whose thread still exists: a deleted chat's threads are
    forgotten, and so is what was said about them.
    """
    if not db.has("tick_events") or not db.has("threads") or any(
            db.column("tick_events", c, "") != c for c in ("thread_id", "message")):
        return
    since = time.time() - FEED_DAYS * 86400
    move_join = db.has("moves") and db.column("tick_events", "move_id", "") == "move_id"
    why_now = db.column("tick_events", "why_now", "''")
    rows = db.rows(
        f"SELECT e.id, e.ts, e.status, e.channel, e.message, e.thread_id, {why_now},"
        + (" m.kind, m.outcome" if move_join else " '', ''")
        + " FROM tick_events e JOIN threads t ON t.id = e.thread_id"
        + (" LEFT JOIN moves m ON m.id = e.move_id" if move_join else "")
        + " WHERE e.ts >= ? AND e.message != '' ORDER BY e.ts DESC, e.id DESC LIMIT ?",
        (since, FEED_ITEMS * 4))
    feed = []
    for eid, ts, status, channel, message, tid, why, kind, outcome in rows:
        state = ledger.delivery_state(status, channel)
        if state not in ("confirmed", "fallback_handoff"):
            continue
        feed.append({"id": eid, "ts": ts, "channel": channel or "", "delivery_state": state,
                     "message": message, "thread_id": tid, "why_now": why or "",
                     "kind": kind or "", "outcome": outcome or ""})
        if len(feed) >= FEED_ITEMS:
            break
    out["feed"] = feed


def _pacing(db: _Reader, out: dict, settings: Any) -> None:
    if db.has("nudges"):
        out["nudges_recent"] = [{"day": d, "count": c} for d, c in db.rows(
            "SELECT day, count FROM nudges ORDER BY day DESC LIMIT 16")]
    if db.has("jitter_targets"):
        row = db.rows("SELECT day, target_ts FROM jitter_targets ORDER BY day DESC LIMIT 1")
        if row:
            out["jitter_today"] = {"day": row[0][0], "target_ts": row[0][1]}
    now = clock.now()
    day = clock.day_key(now)
    has_nudges = db.has("nudges")
    out["today"] = {
        "day": day,
        "home_sent": pacing.sent_today(db.conn, day) if has_nudges else 0,
        "fallback_sent": pacing.sent_today(db.conn, pacing.fallback_key(day)) if has_nudges else 0,
        "cap": settings.max_nudges_per_day,
        "quiet_now": clock.in_quiet_hours(now),
        "quiet_hours": f"{clock.QUIET_START_HOUR:02d}:00–{clock.QUIET_END_HOUR:02d}:00",
        "send_hours": "{:02d}:{:02d}–{:02d}:{:02d}".format(*pacing.WINDOW_START, *pacing.WINDOW_END),
        "timezone": clock.TIMEZONE,
    }


def profile_settings(profile_home: Path) -> Any:
    """The profile's pulse-lite settings, parsed by the plugin's own `Settings`."""
    try:
        import yaml  # type: ignore
        loaded = yaml.safe_load((profile_home / "config.yaml").read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001 - missing yaml or config: plugin defaults
        loaded = None
    raw = paths.section(loaded, "plugins", "entries", paths.PLUGIN_ID, "settings")
    return config.Settings.load(SimpleNamespace(get_config=raw.get))


def _settings_view(settings: Any) -> dict:
    return {name: getattr(settings, name) for name in (
        "enabled", "min_score", "max_nudges_per_day", "jev_gate_enabled",
        "allow_push_fallback", "allow_bot_chat_fallback", "serendipity_enabled",
        "spontaneous_jitter", "scheduler_enabled", "scheduler_interval_minutes")}


def _hermes_sessions(profile_home: Path, out: dict, queued_ids: List[str]) -> None:
    """Home-chat status and queued-chat titles from the profile's state.db.

    The gateway decides liveness at send time; an ended home session is the
    durable signal that nudges cannot post there until the chat is reopened.
    A queued session missing from state.db is flagged; the next scan drops it.
    """
    state_db = profile_home / "state.db"
    key = out.get("home_key") or ""
    if not state_db.is_file():
        return
    try:
        conn = sqlite3.connect(f"file:{state_db}?mode=ro", uri=True, timeout=5)
        try:
            if key:
                row = conn.execute(
                    "SELECT title, ended_at, end_reason FROM sessions WHERE session_key = ?"
                    " ORDER BY started_at DESC LIMIT 1", (key,)).fetchone()
                out["home_chat"] = ({"found": True, "title": row[0], "ended_at": row[1],
                                     "end_reason": row[2]} if row else {"found": False})
            titles: Dict[str, Any] = {}
            scanned = [r["session_id"] for r in out["scans_recent"]]
            wanted = list(dict.fromkeys(queued_ids + scanned))
            for start in range(0, len(wanted), 500):
                chunk = wanted[start:start + 500]
                titles.update(conn.execute(
                    f"SELECT id, title FROM sessions WHERE id IN ({','.join('?' * len(chunk))})",
                    tuple(chunk)).fetchall())
        finally:
            conn.close()
    except sqlite3.Error:
        return
    for entry in out["dirty_recent"]:
        entry["in_state_db"] = entry["session_id"] in titles
        entry["title"] = titles.get(entry["session_id"])
    for entry in out["scans_recent"]:
        entry["title"] = titles.get(entry["session_id"])


def _event_threads(db: _Reader, events: List[dict]) -> Dict[int, dict]:
    """Threads referenced by events, so each row shows what it was about."""
    wanted = list(dict.fromkeys(e["thread_id"] for e in events if e["thread_id"] is not None))[:500]
    if not wanted or not db.has("threads"):
        return {}
    return {tid: {"id": tid, "situation": situation, "status": status}
            for tid, situation, status in db.rows(
                "SELECT id, situation, status FROM threads"
                f" WHERE id IN ({','.join('?' * len(wanted))})", tuple(wanted))}


# Literal stand-ins for event columns that older databases lack.
_EVENT_FALLBACKS = {"message": "''", "candidate": "''", "thread_id": "NULL",
                    "move_id": "NULL", "replanned": "0", "why_now": "''"}


def _events(db: _Reader, hours: int) -> dict:
    ev: Dict[str, Any] = {"window_hours": hours, "feedback_by_verdict": {}, "recent": []}
    summary = ledger.new_summary()
    if db.has("tick_events"):
        since = time.time() - hours * 3600
        columns = [db.column("tick_events", c, _EVENT_FALLBACKS[c]) if c in _EVENT_FALLBACKS
                   else c for c in ledger.EVENT_COLUMNS]
        events = [dict(zip(ledger.EVENT_COLUMNS, r)) for r in db.rows(
            f"SELECT {', '.join(columns)} FROM tick_events WHERE ts >= ?"
            " ORDER BY ts DESC, id DESC LIMIT 5000", (since,))]
        for event in reversed(events):  # oldest first, as the summary expects
            ledger.add_event(summary, event)
        verdicts: Dict[int, dict] = {}
        if db.has("tick_feedback"):
            ev["feedback_by_verdict"] = dict(db.rows(
                "SELECT verdict, COUNT(*) FROM tick_feedback WHERE created_at >= ?"
                " GROUP BY verdict", (since,)))
            for event_id, verdict, note in db.rows(
                    "SELECT event_id, verdict, note FROM tick_feedback ORDER BY id"):
                verdicts[int(event_id)] = {"verdict": str(verdict), "note": str(note or "")}
        recent = events[:RECENT_EVENTS]
        by_thread = _event_threads(db, recent)
        ev["recent"] = [{**ledger.event_view(e), "thread": by_thread.get(e["thread_id"]),
                         "feedback": verdicts.get(e["id"])} for e in recent]
        if db.column("moves", "session_key", "") == "session_key":  # schema v6+
            ev["responses"] = threads.outcome_summary(db.conn, since)
    ev.update({
        "total": summary["total"],
        "by_status": summary["by_status"],
        "by_outcome": summary["by_outcome"],
        "confirmed_sent": summary["confirmed_sent"],
        "fallback_handoffs": summary["fallback_handoffs"],
        "silence_by_cause": summary["silence_by_cause"],
        "scores_histogram": summary["scores"]["histogram"],
        "candidates_total": summary["candidates_total"],
        "threads_updated_total": summary["threads_updated_total"],
        "threads_replanned_total": summary["threads_replanned_total"],
        "scanned_total": summary["scanned_total"],
    })
    return ev


def profile_data(name: str, db_path: Path, hours: int) -> dict:
    out: Dict[str, Any] = {
        "profile": name, "db": str(db_path), "generated_at": time.time(),
        "dirty_count": 0, "dirty_recent": [], "scans_total": 0, "scans_recent": [],
        "home_set": False, "home_set_at": None,
        "threads_by_status": {}, "moves_by_kind": {}, "threads": [], "due_moves": 0,
        "next_move": None, "nudges_recent": [], "jitter_today": None, "today": None,
        "home_key": "", "home_chat": None, "closed_threads": [], "feed": [],
        "events": {"window_hours": hours, "total": 0, "recent": []},
    }
    profile_home = db_path.parent.parent
    settings = profile_settings(profile_home)
    out["settings"] = _settings_view(settings)
    queued_ids: List[str] = []
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5)
    try:
        db = _Reader(conn)
        _queue_and_scans(db, out)
        if db.has("dirty"):
            queued_ids = [r[0] for r in db.rows("SELECT session_id FROM dirty")]
        _threads(db, out)
        _closed_threads(db, out)
        _feed(db, out)
        _pacing(db, out, settings)
        out["events"] = _events(db, hours)
    except sqlite3.Error as exc:  # a broken or partial db must not kill the page
        out["error"] = str(exc)[:200]
    finally:
        conn.close()
    _hermes_sessions(profile_home, out, queued_ids)
    out.pop("home_key")  # identifies a chat; the page only needs its status
    return out


def collect(home: Path, hours: int) -> dict:
    return {
        "generated_at": time.time(),
        "home": str(home),
        "hours": hours,
        "profiles": [profile_data(name, db, hours) for name, db in discover_dbs(home)],
    }


# ── actions ───────────────────────────────────────────────────────────────────

ACTIONS = ("done", "stop", "snooze", "liked", "meh", "step", "tick_feedback")


class ActionError(ValueError):
    """A failed plugin action and its HTTP response information."""

    def __init__(self, message: str, *, status: str = "error",
                 http_status: int = 400, result: Optional[dict] = None):
        super().__init__(message)
        self.status = status
        self.http_status = http_status
        self.result = result or {}


def _checked(action: str, result: Any) -> dict:
    if not isinstance(result, dict):
        raise ActionError(f"{action} failed: invalid plugin response",
                          status="store_error", http_status=500)
    status = str(result.get("status") or "error")
    if status == "ok":
        return result
    if status == "not_found":
        raise ActionError(f"{action} failed: target not found or no longer active",
                          status=status, http_status=404, result=result)
    if status == "store_error":
        raise ActionError(f"{action} failed: {result.get('error') or 'store error'}",
                          status=status, http_status=500, result=result)
    raise ActionError(f"{action} rejected: {status}", status=status, http_status=400, result=result)


def _parse_id(raw_id: Any, name: str) -> int:
    value = None
    if type(raw_id) in (int, str):
        try:
            value = int(raw_id)
        except ValueError:
            pass
    if value is None or not 0 < value < 2**63:
        raise ValueError(f"invalid {name}: {raw_id!r}")
    return value


def execute_action(home: Path, profile: str, action: str, *, thread_id=None, days=None,
                   event_id=None, verdict=None, note=None, step=None, done=None) -> dict:
    """Run one dashboard action against a profile through its deployed plugin."""
    if action not in ACTIONS:
        raise ValueError(f"unknown action: {action!r}")
    dbs = dict(discover_dbs(home))
    if profile not in dbs:
        raise ValueError(f"unknown profile: {profile!r}")
    core = profile_plugin(dbs[profile]).core
    base = {"action": action, "profile": profile}
    if action == "tick_feedback":
        result = _checked(action, core.ledger.record_feedback(event_id, str(verdict or ""),
                                                              note=str(note or "")))
        return {**base, "event_id": event_id, **result}
    if thread_id is None:
        raise ValueError(f"action {action!r} requires thread_id")
    parsed = _parse_id(thread_id, "thread_id")
    if action in ("done", "stop"):
        result = core.threads.close(parsed, declined=action == "stop")
    elif action == "snooze":
        try:
            snooze_days = max(1, min(30, int(days or 3)))
        except (TypeError, ValueError):
            snooze_days = 3
        result = core.threads.snooze(parsed, days=snooze_days)
    elif action == "step":
        if not isinstance(step, str) or not isinstance(done, bool):
            raise ValueError("action 'step' requires a step text and done true/false")
        result = core.threads.set_step(parsed, step, done)
    else:
        result = core.threads.vote(parsed, action)
    return {**base, "thread_id": parsed, **_checked(action, result)}


# ── HTTP ──────────────────────────────────────────────────────────────────────

def render_page(data: Optional[dict] = None) -> bytes:
    """The page; with *data*, a static snapshot that embeds it."""
    page = PAGE_PATH.read_text(encoding="utf-8")
    if data is not None:
        payload = json.dumps(data).replace("</", "<\\/")
        page = page.replace('"use strict";', '"use strict";\nwindow.__PULSE_DATA__ = ' + payload + ";", 1)
    return page.encode("utf-8")


class Handler(BaseHTTPRequestHandler):
    home: Path = Path.home()

    def log_message(self, fmt, *args):
        sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    def _send(self, body: bytes, content_type: str, status: int = 200) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, payload: dict, status: int) -> None:
        self._send(json.dumps(payload).encode("utf-8"), "application/json; charset=utf-8", status)

    def _not_found(self) -> None:
        self.send_response(404)
        self.end_headers()

    def do_GET(self):  # noqa: N802 - stdlib handler API
        parsed = urlparse(self.path)
        if parsed.path == "/api/data":
            try:
                hours = int((parse_qs(parsed.query).get("hours") or [24])[0])
            except ValueError:
                hours = 24
            hours = hours if hours in EVENTS_WINDOWS else 24
            self._send_json(collect(self.home, hours), 200)
        elif parsed.path in ("/", "/index.html"):
            self._send(render_page(), "text/html; charset=utf-8")
        else:
            self._not_found()

    def do_POST(self):  # noqa: N802 - stdlib handler API
        if urlparse(self.path).path != "/api/action":
            self._not_found()
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length <= 0 or length > MAX_BODY:
            self._send_json({"ok": False, "error": "bad body length"}, 400)
            return
        try:
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            if not isinstance(payload, dict):
                raise ValueError("body must be a JSON object")
            result = execute_action(
                self.home, str(payload.get("profile") or ""), str(payload.get("action") or ""),
                thread_id=payload.get("thread_id"), days=payload.get("days"),
                event_id=payload.get("event_id"),
                verdict=payload.get("verdict"), note=payload.get("note"),
                step=payload.get("step"), done=payload.get("done"),
            )
        except ActionError as exc:
            self._send_json({"ok": False, "error": str(exc)[:300],
                             "status": exc.status, "result": exc.result}, exc.http_status)
            return
        except (ValueError, FileNotFoundError, ImportError) as exc:
            self._send_json({"ok": False, "error": str(exc)[:300]}, 400)
            return
        except Exception as exc:  # noqa: BLE001 - surface, don't crash the server
            self._send_json({"ok": False, "error": str(exc)[:300]}, 500)
            return
        self._send_json({"ok": True, "result": result}, 200)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8799)
    ap.add_argument("--home", default=None, help="Hermes home (default: auto-detect)")
    ap.add_argument("--snapshot", default=None,
                    help="Write a static HTML file with embedded data and exit")
    args = ap.parse_args(argv)
    home = Path(args.home) if args.home else default_home()
    if args.snapshot:
        Path(args.snapshot).write_bytes(render_page(collect(home, 24 * 7)))
        print(f"wrote {args.snapshot} (home={home})")
        return 0
    Handler.home = home
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"pulse-lite dashboard on http://{args.host}:{args.port} (home={home})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

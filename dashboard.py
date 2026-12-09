#!/usr/bin/env python3
"""pulse-lite dashboard: see (and steer) what the plugin is doing.

Serves a small page (stdlib only, no dependencies) aggregating every
profile's pulse-lite database: tick ledger outcomes, silence reasons,
gate scores, delivery caps, jitter target, scans, and open items.
Open items can be acted on from the page (Done / Snooze / Meh / Liked);
actions execute the deployed plugin's own close_item / snooze_item /
record_vote functions, imported per profile, so semantics and feedback
recording stay single-owned by the plugin.

Usage:
    python3 dashboard.py [--host 127.0.0.1] [--port 8799] [--home DIR]
    python3 dashboard.py --snapshot out.html   # static page with embedded data

Reads use read-only sqlite connections; only the explicit item actions
write. --home defaults to $HERMES_HOME, then ../.hermes next to this
repo (the usual deployment layout), then ~/.hermes.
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
from urllib.parse import parse_qs, urlparse

from scanner import eligible_tick_verdicts, tick_event_delivery_state

EVENTS_WINDOWS = (24, 24 * 7, 24 * 30)


def default_home() -> Path:
    env = os.environ.get("HERMES_HOME")
    if env:
        return Path(env)
    sibling = Path(__file__).resolve().parent.parent / ".hermes"
    if sibling.is_dir():
        return sibling
    return Path.home() / ".hermes"


def discover_dbs(home: Path):
    """(profile_name, db_path) pairs: root profile plus each profiles/*."""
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


def _tables(conn) -> set:
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    ).fetchall()
    return {str(r[0]) for r in rows}


def _detail_prefix(detail: str) -> str:
    text = str(detail or "").strip()
    for sep in ("(", ":"):
        if sep in text:
            text = text.split(sep, 1)[0].strip()
    return text[:60] or "(none)"


def _latest_feedback(item_entry, topic_entry):
    """Newest of an item-level and a topic-level feedback entry (or None)."""
    candidates = [e for e in (item_entry, topic_entry) if e]
    if not candidates:
        return None
    newest = max(candidates, key=lambda e: e.get("_seq", 0))
    return {"vote": newest["vote"]}


def profile_data(name: str, db_path: Path, hours: int) -> dict:
    out = {
        "profile": name,
        "db": str(db_path),
        "generated_at": time.time(),
        "dirty_count": 0,
        "dirty_recent": [],
        "scans_total": 0,
        "scans_recent": [],
        "home_set": False,
        "home_set_at": None,
        "items_by_status": {},
        "items_by_kind": {},
        "open_topics": [],
        "open_items": [],
        "next_candidate": None,
        "nudges_recent": [],
        "jitter_today": None,
        "events": {
            "window_hours": hours,
            "total": 0,
            "by_status": {},
            "by_outcome": {},
            "confirmed_sent": 0,
            "fallback_handoffs": 0,
            "silence_by_cause": {},
            "scores_histogram": {},
            "candidates_total": 0,
            "items_found_total": 0,
            "scanned_total": 0,
            "feedback_by_verdict": {},
            "recent": [],
        },
    }
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5)
    try:
        tables = _tables(conn)
        if "dirty" in tables:
            out["dirty_count"] = conn.execute(
                "SELECT COUNT(*) FROM dirty").fetchone()[0]
            out["dirty_recent"] = [
                {"session_id": r[0], "ended_at": r[1]}
                for r in conn.execute(
                    "SELECT session_id, ended_at FROM dirty"
                    " ORDER BY ended_at DESC LIMIT 8").fetchall()
            ]
        if "scans" in tables:
            out["scans_total"] = conn.execute(
                "SELECT COUNT(*) FROM scans").fetchone()[0]
            out["scans_recent"] = [
                {"session_id": r[0], "scanned_at": r[1], "items_found": r[2]}
                for r in conn.execute(
                    "SELECT session_id, scanned_at, items_found FROM scans"
                    " ORDER BY scanned_at DESC LIMIT 8").fetchall()
            ]
        if "home" in tables:
            row = conn.execute(
                "SELECT set_at FROM home ORDER BY set_at DESC LIMIT 1").fetchone()
            if row:
                out["home_set"] = True
                out["home_set_at"] = row[0]
        if "items" in tables:
            out["items_by_status"] = {
                str(r[0]): r[1] for r in conn.execute(
                    "SELECT status, COUNT(*) FROM items GROUP BY status").fetchall()
            }
            out["items_by_kind"] = {
                str(r[0]): r[1] for r in conn.execute(
                    "SELECT kind, COUNT(*) FROM items GROUP BY kind").fetchall()
            }
            out["open_topics"] = [
                {"topic": r[0] or "(no topic)", "count": r[1]}
                for r in conn.execute(
                    "SELECT topic, COUNT(*) c FROM items WHERE status='open'"
                    " GROUP BY topic ORDER BY c DESC LIMIT 8").fetchall()
            ]
            cols = {r[1] for r in conn.execute("PRAGMA table_info(items)")}
            has_topic = "topic" in cols
            topic_expr = "topic" if has_topic else "''"
            snooze_expr = "snooze_until" if "snooze_until" in cols else "0"
            rows_items = conn.execute(
                f"SELECT id, kind, text, due, {topic_expr}, created_at, {snooze_expr}"
                " FROM items WHERE status='open' ORDER BY id DESC LIMIT 15"
            ).fetchall()
            # Latest feedback per item/topic so the page can show the effect
            # of Meh/Liked/Snooze clicks on the item itself (these actions
            # do not change status='open'). The newest vote wins across
            # item-level and topic-level rows (record_vote is topic-level,
            # snooze_item is item-level, so either may be latest).
            fb_by_item, fb_by_topic = {}, {}
            if "feedback" in tables:
                for seq, (vote, topic, item_id) in enumerate(conn.execute(
                        "SELECT vote, topic, item_id FROM feedback ORDER BY id")):
                    entry = {"vote": str(vote), "_seq": seq}
                    if item_id is not None:
                        fb_by_item[int(item_id)] = entry
                    if topic:
                        fb_by_topic[str(topic).lower()] = entry
            now_ts = time.time()
            for r in rows_items:
                if not r[6] or float(r[6]) <= now_ts:
                    out["next_candidate"] = {"topic": r[4], "text": r[2]}
                    break
            out["open_items"] = [
                {
                    "id": r[0], "kind": r[1], "text": r[2], "due": r[3],
                    "topic": r[4], "created_at": r[5], "snooze_until": r[6],
                    "feedback": _latest_feedback(fb_by_item.get(r[0]),
                                                 fb_by_topic.get(str(r[4] or "").lower())),
                }
                for r in rows_items
            ]
        if "nudges" in tables:
            out["nudges_recent"] = [
                {"day": r[0], "count": r[1]}
                for r in conn.execute(
                    "SELECT day, count FROM nudges ORDER BY day DESC LIMIT 10"
                ).fetchall()
            ]
        if "jitter_targets" in tables:
            row = conn.execute(
                "SELECT day, target_ts FROM jitter_targets"
                " ORDER BY day DESC LIMIT 1").fetchone()
            if row:
                out["jitter_today"] = {"day": row[0], "target_ts": row[1]}
        if "tick_events" in tables:
            since = time.time() - hours * 3600
            ev = out["events"]
            ev_cols = {r[1] for r in conn.execute(
                "PRAGMA table_info(tick_events)")}
            msg_expr = "message" if "message" in ev_cols else "''"
            cand_expr = "candidate" if "candidate" in ev_cols else "''"
            rows = conn.execute(
                "SELECT ts, source, status, detail, score, reason,"
                " scanned_count, items_found, candidate_count, item_ids, channel,"
                f" id, {msg_expr}, {cand_expr}"
                " FROM tick_events WHERE ts >= ? ORDER BY ts DESC, id DESC"
                " LIMIT 5000",
                (since,),
            ).fetchall()
            fb_by_event = {}
            if "tick_feedback" in tables:
                ev["feedback_by_verdict"] = {
                    str(r[0]): r[1] for r in conn.execute(
                        "SELECT verdict, COUNT(*) FROM tick_feedback"
                        " WHERE created_at >= ? GROUP BY verdict",
                        (since,)).fetchall()
                }
                for ev_id, verdict, note in conn.execute(
                        "SELECT event_id, verdict, note FROM tick_feedback"
                        " ORDER BY id"):
                    fb_by_event[int(ev_id)] = {"verdict": str(verdict),
                                               "note": str(note or "")}
            silence = {"empty", "quiet", "capped", "gated_silent"}
            for (ts, source, status, detail, score, reason, scanned,
                 items_found, candidates, item_ids, channel,
                 _event_id, _message, _candidate) in rows:
                status = str(status or "")
                dstate = tick_event_delivery_state(status, source, channel)
                outcome_key = dstate if dstate in ("fallback_handoff", "unverified") else status
                ev["total"] += 1
                ev["by_status"][status] = ev["by_status"].get(status, 0) + 1
                ev["by_outcome"][outcome_key] = ev["by_outcome"].get(outcome_key, 0) + 1
                if dstate == "confirmed":
                    ev["confirmed_sent"] += 1
                elif dstate == "fallback_handoff":
                    ev["fallback_handoffs"] += 1
                if status in silence:
                    # Why it stayed quiet: the gate's own reason when one was
                    # recorded (e.g. "No candidate cleared the JEV send
                    # threshold."), else the lifecycle detail prefix
                    # (waiting for the window, quiet hours, daily cap).
                    key = str(reason or "").strip()[:80] or _detail_prefix(str(detail or ""))
                    ev["silence_by_cause"][key] = \
                        ev["silence_by_cause"].get(key, 0) + 1
                if score is not None:
                    skey = str(int(float(score)))
                    ev["scores_histogram"][skey] = \
                        ev["scores_histogram"].get(skey, 0) + 1
                ev["candidates_total"] += int(candidates or 0)
                ev["items_found_total"] += int(items_found or 0)
                ev["scanned_total"] += int(scanned or 0)
            # Resolve item_ids so older events (recorded before the
            # message column existed) can still show what they were about.
            items_by_id = {}
            if "items" in tables:
                wanted = []
                for r in rows[:40]:
                    try:
                        wanted += [int(x) for x in json.loads(r[9] or "[]")]
                    except (ValueError, TypeError):
                        pass
                if wanted:
                    qmarks = ",".join("?" * len(wanted))
                    for iid, kind, topic, text, due in conn.execute(
                            f"SELECT id, kind, {topic_expr}, text, due FROM items"
                            f" WHERE id IN ({qmarks})", wanted):
                        items_by_id[iid] = {"id": iid, "kind": kind,
                                            "topic": topic, "text": text,
                                            "due": due}
            def _event_items(raw_ids):
                try:
                    ids = [int(x) for x in json.loads(raw_ids or "[]")]
                except (ValueError, TypeError):
                    return []
                return [items_by_id[i] for i in ids if i in items_by_id]
            ev["recent"] = [
                {
                    "ts": r[0], "source": r[1], "status": r[2], "detail": r[3],
                    "score": r[4], "reason": r[5], "scanned_count": r[6],
                    "items_found": r[7], "candidate_count": r[8],
                    "item_ids": r[9], "channel": r[10], "id": r[11],
                    "message": r[12], "candidate": r[13],
                    "items": _event_items(r[9]),
                    "feedback": fb_by_event.get(r[11]),
                    "delivery_state": tick_event_delivery_state(r[2], r[1], r[10]),
                    "eligible_verdicts": list(eligible_tick_verdicts(r[2], r[1], r[10])),
                }
                for r in rows[:40]
            ]
    except sqlite3.Error as exc:  # a broken/partial db must not kill the page
        out["error"] = str(exc)[:200]
    finally:
        conn.close()
    return out


def collect(home: Path, hours: int) -> dict:
    profiles = [profile_data(name, db, hours) for name, db in discover_dbs(home)]
    return {
        "generated_at": time.time(),
        "home": str(home),
        "hours": hours,
        "profiles": profiles,
    }


# ── Item actions: execute the deployed plugin's own functions ────────────────
# The dashboard never re-implements close/snooze/vote SQL: it imports the
# profile's live pulse-lite package (from <home>/plugins/pulse-lite or
# <home>/profiles/<p>/plugins/pulse-lite) and calls scanner.close_item /
# snooze_item / record_vote, which own status transitions and feedback rows.
# Those paths are sqlite-only (no LLM, no gateway), so they run host-side.

_PLUGIN_CACHE: dict = {}
_PLUGIN_LOCK = threading.Lock()
ACTIONS = ("done", "snooze", "liked", "meh", "tick_feedback")


def _load_scanner(db_path: Path):
    profile_home = db_path.parent.parent  # <home>/pulse-lite/pulse-lite.db
    plugin_dir = profile_home / "plugins" / "pulse-lite"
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
        pkg = importlib.util.module_from_spec(spec)
        sys.modules[name] = pkg
        spec.loader.exec_module(pkg)
        scanner = importlib.import_module(f"{name}.scanner")
        _PLUGIN_CACHE[key] = scanner
        return scanner


class ActionError(ValueError):
    """A failed plugin action and its HTTP response information."""

    def __init__(self, message: str, *, status: str = "error",
                 http_status: int = 400, result: dict | None = None):
        super().__init__(message)
        self.status = status
        self.http_status = http_status
        self.result = result or {}


def _raise_on_action_failure(action: str, result: dict) -> None:
    if not isinstance(result, dict):
        raise ActionError(
            f"{action} failed: invalid plugin response",
            status="store_error", http_status=500, result={},
        )
    status = str(result.get("status") or "error")
    if status == "ok":
        return
    if status == "not_found":
        raise ActionError(
            f"{action} failed: target not found or no longer active",
            status=status, http_status=404, result=result,
        )
    if status == "store_error":
        detail = str(result.get("error") or "store error")
        raise ActionError(
            f"{action} failed: {detail}",
            status=status, http_status=500, result=result,
        )
    raise ActionError(
        f"{action} rejected: {status}",
        status=status, http_status=400, result=result,
    )


def _parse_int_id(raw_id, name: str) -> int:
    if type(raw_id) not in (int, str):
        raise ValueError(f"invalid {name}: {raw_id!r}")
    try:
        value = int(raw_id)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"invalid {name}: {raw_id!r}") from exc
    if not 0 < value < 2**63:
        raise ValueError(f"invalid {name}: {raw_id!r}")
    return value


def execute_action(home: Path, profile: str, action: str, *,
                   item_id=None, days=None, topic=None, event_id=None,
                   verdict=None, note=None) -> dict:
    """Run one dashboard action against a profile via its live plugin code."""
    if action not in ACTIONS:
        raise ValueError(f"unknown action: {action!r}")
    dbs = dict(discover_dbs(home))
    if profile not in dbs:
        raise ValueError(f"unknown profile: {profile!r}")
    db_path = dbs[profile]
    scanner = _load_scanner(db_path)
    if action == "tick_feedback":
        result = scanner.record_tick_feedback(event_id, str(verdict or ""),
                                              note=str(note or ""))
        _raise_on_action_failure(action, result)
        return {"action": action, "profile": profile,
                "event_id": event_id, **result}
    if action in ("liked", "meh"):
        parsed_item_id = _parse_int_id(item_id, "item_id") if item_id is not None else None
        result = scanner.record_vote(
            action, topic=str(topic or ""), item_id=parsed_item_id,
        )
        _raise_on_action_failure(action, result)
        return {"action": action, "profile": profile, **result}
    if item_id is None:
        raise ValueError(f"action {action!r} requires item_id")
    parsed_item_id = _parse_int_id(item_id, "item_id")
    if action == "done":
        result = scanner.close_item(parsed_item_id)
    else:  # snooze
        try:
            days = max(1, min(30, int(days or 3)))
        except (TypeError, ValueError):
            days = 3
        result = scanner.snooze_item(parsed_item_id, days=days)
    _raise_on_action_failure(action, result)
    return {"action": action, "profile": profile, "item_id": parsed_item_id, **result}


PAGE = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>pulse-lite dashboard</title>
<style>
  :root {
    --bg: #0e1319; --panel: #161e28; --panel2: #1b2532;
    --ink: #e8eef4; --muted: #9db2c6; --line: #2a3646;
    --accent: #2dd4bf; --amber: #fbbf24; --red: #f87171;
    --violet: #a78bfa; --blue: #60a5fa; --green: #4ade80;
  }
  * { box-sizing: border-box; }
  html { color-scheme: dark; }
  body { margin: 0; background: var(--bg); color: var(--ink);
    font: 16px/1.55 system-ui, -apple-system, "Segoe UI", sans-serif; }
  ::selection { background: var(--accent); color: #04211d; }
  a { color: var(--accent); }
  header { display: flex; flex-wrap: wrap; gap: .75rem 1.25rem; align-items: baseline;
    padding: 1.1rem 1.5rem .6rem; border-bottom: 1px solid var(--line); }
  header h1 { font-size: 1.35rem; margin: 0; letter-spacing: -.01em; }
  header .sub { color: var(--muted); font-size: .85rem; }
  .spacer { flex: 1; }
  .seg { display: inline-flex; border: 1px solid var(--line); border-radius: 8px; overflow: hidden; }
  .seg button { background: var(--panel); color: var(--muted); border: 0; padding: .35rem .8rem;
    font: inherit; font-size: .85rem; cursor: pointer; }
  .seg button[aria-pressed="true"] { background: var(--accent); color: #04211d; font-weight: 600; }
  .seg button:focus-visible, button:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
  main { padding: 1rem 1.5rem 3rem; max-width: 1240px; margin: 0 auto; }
  section.profile { margin-bottom: 2.2rem; }
  section.profile > h2 { font-size: 1.1rem; margin: 1.4rem 0 .3rem; }
  section.profile > h2 .path { color: var(--muted); font-weight: 400; font-size: .78rem; }
  .facts { display: flex; flex-wrap: wrap; gap: .4rem 1.4rem; color: var(--muted);
    font-size: .85rem; margin-bottom: .8rem; }
  .facts b { color: var(--ink); font-weight: 600; font-variant-numeric: tabular-nums; }
  .grid { display: grid; gap: 1rem; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); }
  .panel { background: var(--panel); border: 1px solid var(--line); border-radius: 12px;
    padding: .9rem 1rem; }
  .panel h3 { margin: 0 0 .6rem; font-size: .92rem; }
  .panel.full { grid-column: 1 / -1; }
  .intro { padding: .7rem 1.5rem 0; margin: 0 auto; max-width: 1240px; color: var(--muted); font-size: .95rem; }
  .intro b { color: var(--ink); }
  .summary { font-size: 1.02rem; background: var(--panel); border: 1px solid var(--line);
    border-radius: 12px; padding: .8rem 1rem; margin: .4rem 0 1rem; max-width: 70ch; }
  .stats { display: grid; gap: .6rem 1.2rem; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr));
    margin-bottom: 1rem; }
  .stat { background: var(--panel); border: 1px solid var(--line); border-radius: 10px; padding: .55rem .8rem; }
  .stat .k { display: block; color: var(--muted); font-size: .78rem; text-transform: uppercase; letter-spacing: .04em; }
  .stat .v { display: block; font-weight: 600; font-size: 1rem; }
  .itemgroup { border-top: 1px solid var(--line); padding: .7rem 0 .3rem; }
  .itemgroup:first-of-type { border-top: 0; padding-top: 0; }
  .itemgroup h4 { margin: .2rem 0 .5rem; font-size: 1rem; display: flex; gap: .5rem; align-items: center; flex-wrap: wrap; }
  .itemrow { padding: .45rem 0 .55rem; border-bottom: 1px dashed #222e3f; }
  .itemrow:last-child { border-bottom: 0; }
  .itemrow.dim { opacity: .62; }
  .itemstatus .chip { margin-right: .35rem; }
  .what { display: block; font-style: italic; margin-top: .2rem; max-width: 72ch; }
  .fbui { display: inline-flex; gap: .45rem; align-items: center; flex-wrap: wrap; margin-top: .4rem; }
  .fbnote { background: var(--panel2); border: 1px solid var(--line); border-radius: 6px;
    color: var(--ink); padding: .18rem .5rem; font: inherit; font-size: .78rem; width: 13rem; }
  .fbnote::placeholder { color: var(--muted); }
  .itemtext { margin: 0; max-width: 78ch; }
  .meta { margin: .15rem 0 .3rem; color: var(--muted); font-size: .82rem; }
  .itemacts { margin: 0; }
  .bar-row { display: grid; grid-template-columns: 12rem 1fr 2.2rem; gap: .5rem;
    align-items: center; font-size: .88rem; margin: .3rem 0; }
  .bar-row .lab { color: var(--muted); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .bar-row .num { text-align: right; font-variant-numeric: tabular-nums; }
  .track { height: .55rem; background: var(--panel2); border-radius: 4px; overflow: hidden; }
  .fill { height: 100%; border-radius: 4px; }
  table { width: 100%; border-collapse: collapse; font-size: .83rem; }
  th { text-align: left; color: var(--muted); font-weight: 600; padding: .3rem .5rem .3rem 0;
    border-bottom: 1px solid var(--line); white-space: nowrap; }
  td { padding: .32rem .5rem .32rem 0; border-bottom: 1px solid #1e2836; vertical-align: top;
    font-variant-numeric: tabular-nums; }
  tr:last-child td { border-bottom: 0; }
  .chip { display: inline-block; padding: .05rem .5rem; border-radius: 999px; font-size: .75rem;
    font-weight: 600; border: 1px solid var(--line); background: var(--panel2); white-space: nowrap; }
  .chip.ok { color: var(--green); } .chip.push { color: var(--accent); }
  .chip.warn { color: var(--amber); } .chip.bad { color: var(--red); }
  .chip.mute { color: var(--muted); } .chip.info { color: var(--blue); }
  .muted { color: var(--muted); } .small { font-size: .8rem; }
  .empty { color: var(--muted); font-size: .85rem; padding: .4rem 0; }
  .topics { display: flex; flex-wrap: wrap; gap: .35rem; }
  .topic { background: var(--panel2); border: 1px solid var(--line); border-radius: 999px;
    padding: .1rem .6rem; font-size: .8rem; }
  .topic b { font-variant-numeric: tabular-nums; }
  .act { background: var(--panel2); color: var(--ink); border: 1px solid var(--line);
    border-radius: 6px; padding: .12rem .5rem; font: inherit; font-size: .75rem;
    cursor: pointer; margin: .1rem .15rem .1rem 0; white-space: nowrap; }
  .act:hover { border-color: var(--accent); }
  .act:disabled { opacity: .45; cursor: wait; }
  .act.danger:hover { border-color: var(--red); }
  #toast { position: fixed; left: 50%; transform: translateX(-50%); bottom: 1.2rem;
    background: var(--panel2); border: 1px solid var(--accent); color: var(--ink);
    border-radius: 10px; padding: .55rem 1rem; font-size: .85rem; display: none;
    max-width: 90vw; z-index: 10; }
  #toast.bad { border-color: var(--red); }
  footer { color: var(--muted); font-size: .8rem; padding: 0 1.5rem 2rem; max-width: 1240px; margin: 0 auto; }
  @media (max-width: 640px) { .bar-row { grid-template-columns: 8.5rem 1fr 2rem; } }
</style>
</head>
<body>
<header>
  <h1>pulse-lite</h1>
  <span class="sub" id="updated">loading…</span>
  <span class="spacer"></span>
  <span class="seg" role="group" aria-label="Time window">
    <button data-hours="24" aria-pressed="true">24h</button>
    <button data-hours="168" aria-pressed="false">7d</button>
    <button data-hours="720" aria-pressed="false">30d</button>
  </span>
  <button id="refreshBtn" style="background:var(--panel);color:var(--muted);border:1px solid var(--line);border-radius:8px;padding:.35rem .8rem;font:inherit;font-size:.85rem;cursor:pointer">Refresh</button>
</header>
<p class="intro"><b>What pulse-lite did lately, and what it&rsquo;s keeping an eye on.</b>
Buttons under an item act on it right away. The detail underneath is there when you want it.</p>
<main id="main"><p class="muted">Loading profile data…</p></main>
<div id="toast" role="status"></div>
<footer>Buttons run the plugin&rsquo;s own actions (close, snooze, feedback) on that profile. This page refreshes every 60s while served live; data is read from each profile&rsquo;s local database.</footer>
<script>
"use strict";
const EMBEDDED = window.__PULSE_DATA__ || null;
let HOURS = 24, timer = null;
const STATUS_CLASS = { delivered: "ok", pushed: "push", fallback_handoff: "info",
  not_live: "warn", empty: "mute", quiet: "mute", capped: "warn", error: "bad",
  deferred: "warn", no_home: "bad", no_injector: "warn", gated_silent: "mute",
  no_ctx: "bad", permission_denied: "bad" };
const STATUS_COLOR = { delivered: "#4ade80", pushed: "#2dd4bf", fallback_handoff: "#60a5fa",
  not_live: "#fbbf24", empty: "#64748b", quiet: "#475569", capped: "#fbbf24",
  error: "#f87171", deferred: "#fbbf24", no_home: "#f87171", no_injector: "#fbbf24",
  gated_silent: "#64748b", permission_denied: "#f87171" };
function esc(s) { return String(s ?? "").replace(/[&<>"']/g, c =>
  ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c])); }
function fmtTime(ts) { if (!ts) return "—";
  const d = new Date(ts * 1000);
  return d.toLocaleString(undefined, {month:"short", day:"numeric", hour:"2-digit", minute:"2-digit"}); }
function fmtAgo(ts) { if (!ts) return "—"; const s = Math.max(0, Date.now()/1000 - ts);
  if (s < 90) return Math.round(s) + "s ago";
  if (s < 5400) return Math.round(s/60) + "m ago";
  if (s < 129600) return Math.round(s/3600) + "h ago";
  return Math.round(s/86400) + "d ago"; }
function bars(obj, colorOf) {
  const entries = Object.entries(obj || {}).sort((a, b) => b[1] - a[1]);
  if (!entries.length) return '<p class="empty">None recorded in this window.</p>';
  const max = entries[0][1] || 1;
  return entries.map(([k, v]) => {
    const c = (colorOf && colorOf(k)) || "#2dd4bf";
    return `<div class="bar-row"><span class="lab" title="${esc(k)}">${esc(k)}</span>` +
      `<span class="track"><span class="fill" style="display:block;width:${Math.max(2, v/max*100)}%;background:${c}"></span></span>` +
      `<span class="num">${v}</span></div>`;
  }).join("");
}
function chip(status) { const cls = STATUS_CLASS[status] || "info";
  return `<span class="chip ${cls}">${esc(status || "?")}</span>`; }
const STATUS_PLAIN = { delivered: "Posted in Hermes chat", pushed: "Sent to your phone",
  fallback_handoff: "Chat wasn't open — handed off to fallback",
  unverified: "Home-chat delivery unverified",
  not_live: "Chat wasn't open — not sent", empty: "Stayed silent",
  quiet: "Quiet hours (10pm–7am)", capped: "Daily limit reached", error: "Error",
  deferred: "Postponed (chat not reachable)", no_home: "No home chat set",
  no_injector: "No chat connection available", gated_silent: "Stayed silent — gate said no",
  permission_denied: "Blocked by Hermes permissions" };
const FB_LABEL = { worth_it: "Worth it", not_worth_it: "Not worth it",
  good_silent: "Good call staying silent", should_have_spoken: "Should have spoken" };
const KIND_PLAIN = { commitment: "You said you'd do this",
  promise: "Hermes promised to follow up", watch: "Watching for a change",
  curiosity: "You're curious about this" };
function silenceHuman(detail) {
  const d = String(detail || "").toLowerCase();
  if (d.includes("waiting for spontaneous")) return "Waiting for its next check-in time";
  if (d.includes("decision gate held back")) return "Checked candidates — none worth interrupting you";
  if (d.includes("no candidates")) return "Nothing to follow up on yet";
  if (d.includes("already nudged") || d.includes("cap reached")) return "Daily limit already reached";
  if (d.includes("quiet hours")) return "Quiet hours (10pm–7am)";
  return String(detail || "(no reason recorded)");
}
function plural(n, one, many) { return n + " " + (n === 1 ? one : many); }
function plainSummary(p, last) {
  if (p.error) return "There's a problem reading this profile's data: " + p.error;
  const ev = p.events || {};
  let s = "";
  if (!ev.total) {
    s = "No checks recorded in this window yet.";
  } else if (last) {
    const ago = fmtAgo(last.ts);
    if (last.status === "pushed") s = "Last check " + ago + ": it sent you a nudge on your phone.";
    else if (last.status === "delivered") s = "Last check " + ago + ": it posted a nudge in your Hermes chat.";
    else if (last.delivery_state === "fallback_handoff") s = "Last check " + ago + ": your Hermes chat wasn't open, so it handed the nudge off to fallback.";
    else if (last.status === "not_live") s = "Last check " + ago + ": your Hermes chat wasn't open, so nothing was sent.";
    else if (last.status === "empty" || last.status === "gated_silent")
      s = "Last check " + ago + ": it stayed silent — " + silenceHuman(last.detail).toLowerCase() + ".";
    else s = "Last check " + ago + ": " + (STATUS_PLAIN[last.status] || last.status).toLowerCase() + ".";
  }
  if (p.jitter_today) s += " Next check-in window: " + fmtTime(p.jitter_today.target_ts) + ".";
  const open = (p.items_by_status || {}).open ?? (p.open_items || []).length;
  const topicCount = (p.open_topics || []).length;
  s += " It's keeping an eye on " + plural(open, "thing", "things") +
       (topicCount ? " across " + plural(topicCount, "topic", "topics") : "") + ", and " +
       (p.dirty_count ? plural(p.dirty_count, "chat is", "chats are") + " waiting to be read."
                      : "no chats are waiting to be read.");
  return s;
}
function profileSection(p) {
  const ev = p.events || {};
  const openCount = (p.items_by_status || {}).open ?? (p.open_items || []).length;
  const last = (ev.recent || [])[0] || null;
  const sent = ev.confirmed_sent ?? ((ev.by_status?.pushed || 0) + (ev.by_status?.delivered || 0));
  const handoffs = ev.fallback_handoffs ?? 0;
  let health, healthCls;
  if (p.error) { health = "Problem reading data"; healthCls = "bad"; }
  else if (sent > 0) { health = "Working — sent " + sent + " in this window"; healthCls = "ok"; }
  else if (handoffs > 0) { health = "Working — " + plural(handoffs, "fallback handoff", "fallback handoffs"); healthCls = "info"; }
  else if (ev.total > 0) { health = "Working — staying quiet"; healthCls = "mute"; }
  else { health = "No checks recorded yet"; healthCls = "mute"; }

  const stats = [
    ["Checks run", (ev.total ?? 0) + " in " + (ev.window_hours ?? 24) + "h"],
    ["Last check", last ? fmtAgo(last.ts) : "—"],
    ["Waiting to be read", p.dirty_count ? plural(p.dirty_count, "chat", "chats") : "Nothing waiting"],
    ["Being tracked", plural(openCount, "item", "items")],
    ["Chats read so far", p.scans_total ?? 0],
    ["Home chat", p.home_set ? "Set · " + fmtAgo(p.home_set_at) : "Not set (phone fallback used)"],
  ].map(([k, v]) => `<div class="stat"><span class="k">${esc(k)}</span><span class="v">${esc(v)}</span></div>`).join("");

  const outcomes = {};
  for (const [st, n] of Object.entries(ev.by_outcome || ev.by_status || {})) {
    const lab = STATUS_PLAIN[st] || st;
    outcomes[lab] = (outcomes[lab] || 0) + n;
  }
  const silence = {};
  for (const [d, n] of Object.entries(ev.silence_by_cause || {})) {
    const lab = silenceHuman(d);
    silence[lab] = (silence[lab] || 0) + n;
  }
  const scores = {};
  for (const [s, n] of Object.entries(ev.scores_histogram || {})) scores["Score " + s] = n;

  const actBtn = (profile, action, label, id, topic, days, danger) =>
    `<button class="act${danger ? " danger" : ""}"${EMBEDDED ? " disabled" : ""} data-profile="${esc(profile)}" ` +
    `data-action="${action}" data-id="${id}" data-topic="${esc(topic || "")}"` +
    `${days ? ` data-days="${days}"` : ""}>${label}</button>`;
  const groups = new Map();
  for (const i of (p.open_items || [])) {
    const t = i.topic || "(no topic)";
    if (!groups.has(t)) groups.set(t, []);
    groups.get(t).push(i);
  }
  const itemsHtml = [...groups.entries()].map(([topic, list]) => {
    const rows = list.map(i => {
      const snoozed = i.snooze_until && i.snooze_until > Date.now() / 1000;
      const fb = i.feedback && i.feedback.vote;
      let chips = `<span class="itemstatus"></span>`;
      if (snoozed) chips += ` <span class="chip warn">Snoozed until ${fmtTime(i.snooze_until)}</span>`;
      if (fb === "meh") chips += ` <span class="chip bad">You marked this Meh</span>`;
      else if (fb === "liked") chips += ` <span class="chip ok">You liked this</span>`;
      else if (fb === "snooze" && !snoozed) chips += ` <span class="chip warn">Snoozed</span>`;
      return `<div class="itemrow${snoozed ? " dim" : ""}"><p class="itemtext">${esc(String(i.text || "").slice(0, 180))}</p>` +
      `<p class="meta">${esc(KIND_PLAIN[i.kind] || i.kind)} · ${fmtAgo(i.created_at)}` +
      `${i.due ? " · Due " + esc(i.due) : ""} · #${i.id}</p>` +
      `<p class="itemacts">${chips}${actBtn(p.profile, "done", "Done", i.id, i.topic, null, true)}` +
      `${actBtn(p.profile, "snooze", "Snooze 3d", i.id, i.topic, 3)}` +
      `${actBtn(p.profile, "meh", "Meh", i.id, i.topic, null)}` +
      `${actBtn(p.profile, "liked", "Liked", i.id, i.topic, null)}</p></div>`;
    }).join("");
    return `<div class="itemgroup"><h4>${esc(topic)}` +
      (list.length > 1 ? ` <span class="chip mute">×${list.length} similar</span>` : "") +
      `</h4>${rows}</div>`;
  }).join("");

  const fbBtn = (profile, eventId, verdict, label) =>
    `<button class="act"${EMBEDDED ? " disabled" : ""} data-profile="${esc(profile)}" ` +
    `data-action="tick_feedback" data-event-id="${eventId}" data-verdict="${verdict}">${label}</button>`;
  const fbChip = (fb) =>
    `<span class="chip ${fb.verdict === "worth_it" || fb.verdict === "good_silent" ? "ok" : "warn"}"` +
    `${fb.note ? ` title="${esc(fb.note)}"` : ""}>${esc(FB_LABEL[fb.verdict] || fb.verdict)}</span>` +
    `${fb.note ? ` <span class="muted small">“${esc(fb.note)}”</span>` : ""}`;
  const recent = (ev.recent || []).map(e => {
    const dstate = e.delivery_state;
    const confirmed = dstate === "confirmed";
    const handoff = dstate === "fallback_handoff";
    const unverified = dstate === "unverified";
    const outcomeKey = handoff || unverified ? dstate : e.status;
    const isWaiting = String(e.detail || "").startsWith("waiting for spontaneous");
    const itemsLine = e.items && e.items.length
      ? `<span class="what muted">About: ${esc(e.items.map(i => i.text).join(" · ").slice(0, 200))}</span>`
      : "";
    let what = "";
    if (confirmed) {
      what = e.message
        ? `<span class="what">“${esc(String(e.message).slice(0, 220))}”</span>`
        : e.candidate
          ? `<span class="what muted">Considered: ${esc(String(e.candidate).slice(0, 180))}</span>`
          : itemsLine;
    } else if (handoff || unverified) {
      const label = handoff ? "Handed off" : "Accepted by the gateway";
      what = (e.message ? `<span class="what muted">${label}: “${esc(String(e.message).slice(0, 220))}”</span>` : "") +
        (e.candidate ? `<span class="what muted">Considered: ${esc(String(e.candidate).slice(0, 180))}</span>` : "") ||
        itemsLine;
    } else {
      what = (e.message ? `<span class="what muted">Draft (not sent): “${esc(String(e.message).slice(0, 220))}”</span>` : "") +
        (e.candidate ? `<span class="what muted">Considered: ${esc(String(e.candidate).slice(0, 180))}</span>` : "") ||
        itemsLine ||
        (isWaiting && p.next_candidate
          ? `<span class="what muted">Next check-in would consider: ${esc(p.next_candidate.topic || "")} — ${esc(String(p.next_candidate.text || "").slice(0, 160))}</span>` : "");
    }
    const detailLine = isWaiting
      ? `<br><span class="muted small">Not check-in time yet` +
        (p.jitter_today && p.jitter_today.target_ts > Date.now() / 1000 - 3600
          ? ` — next around ${fmtTime(p.jitter_today.target_ts)}` : "") +
        `. Nothing was evaluated.</span>`
      : e.detail ? `<br><span class="muted small">${esc(e.detail)}</span>` : "";
    const reasonLine = !confirmed && e.reason
      ? `<br><span class="muted small">Why: ${esc(e.reason)}</span>` : "";
    const badge = confirmed
      ? ` <span class="chip ${e.status === "pushed" ? "push" : "ok"}">${esc(e.channel || e.status)}</span>`
      : handoff
        ? ` <span class="chip info">fallback handoff</span>`
        : (!unverified && e.source === "nudge" && e.status !== "empty"
            ? ` <span class="chip warn">manual · not sent</span>` : "");
    const eligible = e.eligible_verdicts || [];
    const verdictBtns = {
      worth_it: "Worth it", not_worth_it: "Not worth it",
      good_silent: "Good call", should_have_spoken: "Should have spoken",
    };
    let fbUi = "";
    if (e.feedback) fbUi = `<span class="fbui">${fbChip(e.feedback)}</span>`;
    else if (!EMBEDDED && eligible.length) fbUi = `<span class="fbui">` +
      eligible.filter(v => verdictBtns[v]).map(v => fbBtn(p.profile, e.id, v, verdictBtns[v])).join("") +
      `<input class="fbnote" data-event-id="${e.id}" placeholder="note (optional)" maxlength="200" aria-label="Feedback note"></span>`;
    return `<tr><td><b>${fmtAgo(e.ts)}</b><br><span class="muted small">${fmtTime(e.ts)}</span></td>` +
      `<td>${esc(STATUS_PLAIN[outcomeKey] || outcomeKey)}${badge}${what}` +
      `${detailLine}${reasonLine}${fbUi}</td>` +
      `<td>${e.score ?? "—"}</td></tr>`;
  }).join("");
  const fbSummary = Object.entries(ev.feedback_by_verdict || {})
    .map(([v, n]) => `${esc(FB_LABEL[v] || v)} ×${n}`).join(" · ");

  const summary = plainSummary(p, last);
  return `<section class="profile"><h2>${esc(p.profile)} ` +
    `<span class="chip ${healthCls}">${esc(health)}</span></h2>` +
    `<p class="summary">${esc(summary)}</p>` +
    `<div class="stats">${stats}</div>` +
    (p.error ? `<p class="chip bad">Couldn't read this database: ${esc(p.error)}</p>` : "") +
    `<div class="grid">` +
    `<div class="panel"><h3>What happened</h3>${bars(outcomes, k => STATUS_COLOR[Object.keys(STATUS_PLAIN).find(s => STATUS_PLAIN[s] === k)] || "#2dd4bf")}</div>` +
    `<div class="panel"><h3>When it stayed quiet, why</h3>${bars(silence, () => "#fbbf24")}</div>` +
    `<div class="panel"><h3>How sure was the gate?</h3>` +
      (Object.keys(scores).length ? bars(scores, () => "#a78bfa") :
        '<p class="empty">It hasn&rsquo;t scored anything in this window yet — scoring only happens when a check-in time arrives.</p>') +
      `<p class="small muted">In this window it looked at ${plural(ev.candidates_total ?? 0, "possible nudge", "possible nudges")}, read ${plural(ev.scanned_total ?? 0, "chat", "chats")}, and found ${plural(ev.items_found_total ?? 0, "new thing", "new things")} to track.</p></div>` +
    `<div class="panel full"><h3>Being tracked</h3>` +
      (itemsHtml || '<p class="empty">Nothing being tracked right now. New follow-ups appear here after a chat ends and is read.</p>') + `</div>` +
    `<div class="panel full"><h3>Recent activity</h3>` +
      (fbSummary ? `<p class="small muted">Your verdicts: ${fbSummary}</p>` : "") +
      (recent ? `<table><tr><th>When</th><th>What happened</th><th>Gate score</th></tr>${recent}</table>`
              : '<p class="empty">No checks recorded in this window yet.</p>') + `</div>` +
    `</div></section>`;
}

function render(data) {
  document.getElementById("updated").textContent =
    "updated " + new Date(data.generated_at * 1000).toLocaleTimeString() +
    " · home " + data.home;
  const main = document.getElementById("main");
  main.innerHTML = data.profiles && data.profiles.length
    ? data.profiles.map(profileSection).join("")
    : '<p class="empty">No pulse-lite databases found under this home.</p>';
}
async function load() {
  if (EMBEDDED) { render(EMBEDDED); return; }
  try {
    const r = await fetch("/api/data?hours=" + HOURS, { cache: "no-store" });
    render(await r.json());
  } catch (err) {
    document.getElementById("main").innerHTML =
      `<p class="chip bad">Failed to load data: ${esc(err.message)}. Is the dashboard server running?</p>`;
  }
}
document.querySelectorAll("[data-hours]").forEach(btn => {
  btn.addEventListener("click", () => {
    HOURS = Number(btn.dataset.hours);
    document.querySelectorAll("[data-hours]").forEach(b =>
      b.setAttribute("aria-pressed", String(b === btn)));
    load();
  });
});
document.getElementById("refreshBtn").addEventListener("click", load);
let toastTimer = null;
function showToast(msg, bad) {
  const t = document.getElementById("toast");
  t.textContent = msg; t.className = bad ? "bad" : ""; t.style.display = "block";
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { t.style.display = "none"; }, 4000);
}
document.addEventListener("click", async (ev) => {
  const btn = ev.target.closest(".act");
  if (!btn || EMBEDDED) return;
  const { profile, action, id, topic, days } = btn.dataset;
  if (action === "tick_feedback") {
    const eventId = Number(btn.dataset.eventId);
    const noteInput = btn.closest("tr")?.querySelector(".fbnote");
    const note = noteInput ? noteInput.value.trim() : "";
    btn.disabled = true;
    try {
      const r = await fetch("/api/action", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ profile, action: "tick_feedback",
          event_id: eventId, verdict: btn.dataset.verdict, note }),
      });
      let payload = {};
      try { payload = await r.json(); } catch (_) {}
      if (!r.ok || !payload.ok) {
        const err = new Error(payload.error || ("HTTP " + r.status));
        err.httpStatus = r.status;
        err.actionStatus = payload.status;
        throw err;
      }
      const slot = btn.closest(".fbui");
      if (slot) slot.innerHTML =
        `<span class="chip ${btn.dataset.verdict === "worth_it" || btn.dataset.verdict === "good_silent" ? "ok" : "warn"}">${esc(btn.textContent)}</span>` +
        (note ? ` <span class="muted small">“${esc(note)}”</span>` : "");
      showToast("Feedback recorded — thanks, this trains the gate via evals.", false);
      load();
    } catch (err) {
      showToast("Feedback failed: " + err.message, true);
      if (err.httpStatus === 404 || err.actionStatus === "not_found") load();
      else btn.disabled = false;
    }
    return;
  }
  if (action === "done" && !confirm("Close item #" + id + "? It will not be nudged again.")) return;
  btn.disabled = true;
  try {
    const r = await fetch("/api/action", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ profile, action,
        item_id: Number(id), topic: topic || undefined,
        days: days ? Number(days) : undefined }),
    });
    let payload = {};
    try { payload = await r.json(); } catch (_) {}
    if (!r.ok || !payload.ok) {
      const err = new Error(payload.error || ("HTTP " + r.status));
      err.httpStatus = r.status;
      err.actionStatus = payload.status;
      throw err;
    }
    // Optimistic on-row feedback: show the effect on the item itself right
    // away (the reload below then re-renders the authoritative state).
    const row = btn.closest(".itemrow");
    if (row) {
      const slot = row.querySelector(".itemstatus");
      const chip = (cls, label) => `<span class="chip ${cls}">${label}</span>`;
      if (slot) {
        if (action === "done") slot.innerHTML = chip("ok", "Done ✓");
        else if (action === "snooze") slot.innerHTML = chip("warn", "Snoozed" +
          (days ? " for " + days + "d" : ""));
        else if (action === "meh") slot.innerHTML = chip("bad", "You marked this Meh");
        else if (action === "liked") slot.innerHTML = chip("ok", "You liked this");
      }
      if (action === "done" || action === "snooze") row.classList.add("dim");
      row.querySelectorAll(".act").forEach(b => { b.disabled = true; });
    }
    showToast(action + " applied to #" + id + " (" + profile + ")", false);
    await load();
  } catch (err) {
    showToast("Action failed: " + err.message, true);
    if (err.httpStatus === 404 || err.actionStatus === "not_found") load();
    else btn.disabled = false;
  }
});
if (EMBEDDED) {
  document.querySelector("[data-hours]").closest(".seg").style.display = "none";
  document.getElementById("refreshBtn").style.display = "none";
}
load();
if (!EMBEDDED) timer = setInterval(load, 60000);
</script>
</body>
</html>
"""


def render_page(data=None) -> bytes:
    page = PAGE
    if data is not None:
        payload = json.dumps(data).replace("</script>", "<\\/script>")
        page = page.replace(
            '"use strict";',
            '"use strict";\nwindow.__PULSE_DATA__ = ' + payload + ";",
            1,
        )
    return page.encode("utf-8")


class Handler(BaseHTTPRequestHandler):
    home: Path = Path.home()

    def log_message(self, fmt, *args):  # keep console quiet-ish
        sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    def _send(self, body: bytes, content_type: str):
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):  # noqa: N802 - stdlib handler API
        parsed = urlparse(self.path)
        if parsed.path == "/api/data":
            qs = parse_qs(parsed.query)
            try:
                hours = int((qs.get("hours") or [24])[0])
            except ValueError:
                hours = 24
            if hours not in EVENTS_WINDOWS:
                hours = 24
            body = json.dumps(collect(self.home, hours)).encode("utf-8")
            self._send(body, "application/json; charset=utf-8")
        elif parsed.path in ("/", "/index.html"):
            self._send(render_page(), "text/html; charset=utf-8")
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):  # noqa: N802 - stdlib handler API
        parsed = urlparse(self.path)
        if parsed.path != "/api/action":
            self.send_response(404)
            self.end_headers()
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length <= 0 or length > 16384:
            self._send_json({"ok": False, "error": "bad body length"}, 400)
            return
        try:
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            if not isinstance(payload, dict):
                raise ValueError("body must be a JSON object")
            result = execute_action(
                self.home,
                str(payload.get("profile") or ""),
                str(payload.get("action") or ""),
                item_id=payload.get("item_id"),
                days=payload.get("days"),
                topic=payload.get("topic"),
                event_id=payload.get("event_id"),
                verdict=payload.get("verdict"),
                note=payload.get("note"),
            )
        except ActionError as exc:
            self._send_json(
                {"ok": False, "error": str(exc)[:300],
                 "status": exc.status, "result": exc.result},
                exc.http_status,
            )
            return
        except (ValueError, FileNotFoundError, ImportError) as exc:
            self._send_json({"ok": False, "error": str(exc)[:300]}, 400)
            return
        except Exception as exc:  # noqa: BLE001 - surface, don't crash the server
            self._send_json({"ok": False, "error": str(exc)[:300]}, 500)
            return
        self._send_json({"ok": True, "result": result}, 200)

    def _send_json(self, payload: dict, status: int):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)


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
        hours = 24 * 7
        Path(args.snapshot).write_bytes(render_page(collect(home, hours)))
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

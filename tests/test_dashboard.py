"""Tests for dashboard.py: the threads read model and thread actions
(Done/Stop/Snooze/Meh/Liked), tick verdicts, and old-database tolerance.

Actions must execute the deployed plugin's own core functions against a
per-profile layout: <home>/profiles/<p>/plugins/pulse-lite/ (code) plus
<home>/profiles/<p>/pulse-lite/pulse-lite.db (data), mirroring a real
deployment. Run from repo root: python3 -m unittest discover -s tests
"""
from __future__ import annotations

import importlib
import json
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import types
import unittest
import urllib.error
import urllib.request
from datetime import datetime
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import dashboard  # noqa: E402


def _make_profile_plugin(profile_home: Path) -> None:
    """Copy the runtime plugin (`__init__.py` + `core/`) into a profile."""
    plugin_dir = profile_home / "plugins" / "pulse-lite"
    plugin_dir.mkdir(parents=True)
    shutil.copy(ROOT / "__init__.py", plugin_dir / "__init__.py")
    shutil.copytree(ROOT / "core", plugin_dir / "core",
                    ignore=shutil.ignore_patterns("__pycache__"))


class _PluginFixture:
    """Loads the profile's deployed plugin and exposes its core modules."""

    def _load_plugin(self):
        self.pkg = dashboard.profile_plugin(self.db)
        for name in ("clock", "config", "engine", "host", "ledger", "pacing",
                     "runtime", "store", "threads"):
            setattr(self, name, importlib.import_module(f"{self.pkg.__name__}.core.{name}"))

    def _do_nudge(self):
        """The manual nudge as the tool/slash path wires it (runtime CTX)."""
        return self.engine.nudge(self.config.Settings(), inject=self.runtime.injector())

    def _prune(self, now):
        with self.store.transaction() as conn:
            self.pacing.prune(conn, now)

    def _move(self, kind="ask", brief="Ask which week", why="dates are open",
              start=-86400, end=7 * 86400):
        now = time.time()
        return self.threads.Move(kind, brief, why, now + start, now + end)

    def _insert_thread(self, situation="Planning a trip to Japan", *, status="active",
                       moves=None, unknown=("which week",), horizon="ongoing"):
        """A thread created through the plugin's own store API."""
        fields = {"situation": situation, "known": ["wants to go in spring"],
                  "unknown": list(unknown), "horizon": horizon, "status": status}
        update = self.threads.ThreadUpdate(
            None, fields, tuple(moves) if moves is not None else (self._move(),), "evidence")
        with self.store.transaction() as conn:
            return self.threads.apply(conn, [update], now=time.time(), session_id="s1")[0]

    def _thread_row(self, thread_id):
        conn = sqlite3.connect(f"file:{self.db}?mode=ro", uri=True)
        try:
            return conn.execute("SELECT status, closed_reason, snooze_until FROM threads"
                                " WHERE id=?", (thread_id,)).fetchone()
        finally:
            conn.close()

    def _feedback(self):
        conn = sqlite3.connect(f"file:{self.db}?mode=ro", uri=True)
        try:
            return conn.execute("SELECT vote, thread_id FROM feedback ORDER BY id").fetchall()
        finally:
            conn.close()

    def _last_event_id(self):
        conn = self.store.connect()
        try:
            return conn.execute("SELECT id FROM tick_events ORDER BY id DESC LIMIT 1").fetchone()[0]
        finally:
            conn.close()


class DashboardActionTests(_PluginFixture, unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="pulse-dash-test-"))
        self.home = self.tmp / "home"
        self.profile_home = self.home / "profiles" / "testp"
        _make_profile_plugin(self.profile_home)
        self.db = self.profile_home / "pulse-lite" / "pulse-lite.db"
        self.db.parent.mkdir(parents=True, exist_ok=True)
        self._load_plugin()

    def tearDown(self):
        # Unique tmp plugin dirs per test: cached modules stay harmless.
        import shutil as _sh
        _sh.rmtree(self.tmp, ignore_errors=True)

    def test_step_action_ticks_through_the_plugin(self):
        thread_id = self._insert_thread()
        update = self.threads.ThreadUpdate(thread_id, {
            "title": "Japan trip", "steps": [{"text": "Book flights", "done": False}]})
        with self.store.transaction() as conn:
            self.threads.apply(conn, [update], now=time.time())
        result = dashboard.execute_action(self.home, "testp", "step", thread_id=thread_id,
                                          step="Book flights", done=True)
        self.assertEqual((result["status"], result["done"]), ("ok", True))
        thread = dashboard.profile_data("testp", self.db, 24)["threads"][0]
        self.assertEqual((thread["title"], thread["steps"]),
                         ("Japan trip", [{"text": "Book flights", "done": True}]))
        with self.assertRaises(dashboard.ActionError) as stale:
            dashboard.execute_action(self.home, "testp", "step", thread_id=thread_id,
                                     step="Book a hotel", done=True)
        self.assertEqual(stale.exception.http_status, 404)
        with self.assertRaises(ValueError):
            dashboard.execute_action(self.home, "testp", "step", thread_id=thread_id,
                                     step="Book flights", done="yes")
        self.assertEqual(self._feedback(), [])  # a tick is not a vote

    def test_done_closes_thread_and_records_feedback(self):
        thread_id = self._insert_thread()
        result = dashboard.execute_action(self.home, "testp", "done", thread_id=thread_id)
        self.assertEqual((result["status"], result["thread_id"]), ("ok", thread_id))
        self.assertEqual(self._thread_row(thread_id)[:2], ("closed", "user marked done"))
        self.assertEqual(self._feedback(), [("done", thread_id)])
        self.assertEqual(dashboard.profile_data("testp", self.db, 24)["threads"], [])

    def test_goals_and_feed_read_model(self):
        """Closed threads list the cleared goals; the feed keeps only messages
        that reached the user about a thread that still exists, newest first."""
        open_id = self._insert_thread("Planning a trip to Japan")
        closed_id = self._insert_thread("Fixing the bike")
        dashboard.execute_action(self.home, "testp", "done", thread_id=closed_id)
        record = self.ledger.record_event
        record({"status": "delivered", "channel": "home", "message": "How is Japan going?",
                "thread_id": open_id})
        record({"status": "pushed", "channel": "push", "message": "Bike all set?",
                "thread_id": closed_id})
        record({"status": "not_live", "channel": "fallback", "message": "Handed off",
                "thread_id": open_id})
        for unsent in ({"status": "not_live", "message": "never sent", "thread_id": open_id},
                       {"status": "empty", "message": "", "thread_id": open_id},
                       {"status": "delivered", "channel": "home", "message": "forgotten chat",
                        "thread_id": 9999}):
            record(unsent)

        data = dashboard.profile_data("testp", self.db, 24)
        self.assertEqual([(c["id"], c["situation"], c["closed_reason"]) for c in data["closed_threads"]],
                         [(closed_id, "Fixing the bike", "user marked done")])
        self.assertEqual(data["closed_threads"][0]["known"], ["wants to go in spring"])
        self.assertEqual(
            [(f["message"], f["thread_id"], f["delivery_state"], f["channel"]) for f in data["feed"]],
            [("Handed off", open_id, "fallback_handoff", "fallback"),
             ("Bike all set?", closed_id, "confirmed", "push"),
             ("How is Japan going?", open_id, "confirmed", "home")])

    def test_stop_closes_thread_as_declined(self):
        thread_id = self._insert_thread()
        result = dashboard.execute_action(self.home, "testp", "stop", thread_id=str(thread_id))
        self.assertEqual(result["status"], "ok")
        self.assertEqual(self._thread_row(thread_id)[:2], ("closed", "user asked to stop"))
        self.assertEqual(self._feedback(), [("stop", thread_id)])

    def test_snooze_sets_until_and_records_feedback(self):
        thread_id = self._insert_thread()
        before = time.time()
        result = dashboard.execute_action(self.home, "testp", "snooze",
                                          thread_id=thread_id, days=7)
        self.assertEqual(result["status"], "ok")
        status, _reason, snooze_until = self._thread_row(thread_id)
        self.assertEqual(status, "active")
        self.assertGreater(snooze_until, before + 6 * 86400)
        self.assertEqual(self._feedback(), [("snooze", thread_id)])
        thread = dashboard.profile_data("testp", self.db, 24)["threads"][0]
        self.assertEqual(thread["snooze_until"], snooze_until)
        self.assertEqual(thread["feedback"], {"vote": "snooze"})

    def test_votes_keep_thread_open_and_show_latest(self):
        thread_id = self._insert_thread()
        dashboard.execute_action(self.home, "testp", "liked", thread_id=thread_id)
        result = dashboard.execute_action(self.home, "testp", "meh", thread_id=thread_id)
        self.assertEqual((result["status"], result["vote"]), ("ok", "meh"))
        self.assertEqual(self._thread_row(thread_id)[0], "active")
        self.assertEqual(self._feedback(), [("liked", thread_id), ("meh", thread_id)])
        thread = dashboard.profile_data("testp", self.db, 24)["threads"][0]
        self.assertEqual(thread["feedback"], {"vote": "meh"})

    def test_thread_read_model_shape(self):
        thread_id = self._insert_thread(moves=[
            self._move("remind", "Mention the passport", "it expires soon", start=86400),
            self._move("ask", "Ask which week", "dates are open")])
        sent_move = self._move("check_in", "Ask how booking went", "booked last week")
        with self.store.transaction() as conn:
            move_id = conn.execute(
                "INSERT INTO moves(thread_id, kind, brief, why, not_before, expires,"
                " created_at) VALUES(?, ?, ?, ?, ?, ?, ?)",
                (thread_id, sent_move.kind, sent_move.brief, sent_move.why,
                 sent_move.not_before, sent_move.expires, time.time())).lastrowid
            self.threads.mark_sent(conn, move_id, now=time.time())
        dormant_id = self._insert_thread("Learning the guitar", status="dormant", moves=[])
        self._insert_thread("Finished errand", status="closed", moves=[])

        data = dashboard.profile_data("testp", self.db, 24)
        self.assertEqual(data["threads_by_status"], {"active": 1, "dormant": 1, "closed": 1})
        self.assertEqual(data["moves_by_kind"], {"remind": 1, "ask": 1})
        self.assertEqual([t["id"] for t in data["threads"]], [thread_id, dormant_id])
        thread = data["threads"][0]
        day = lambda ts: self.clock.day_key(self.clock.from_ts(ts))  # noqa: E731
        today = day(time.time())
        self.assertEqual(thread["situation"], "Planning a trip to Japan")
        self.assertEqual(thread["known"], ["wants to go in spring"])
        self.assertEqual(thread["unknown"], ["which week"])
        self.assertEqual((thread["horizon"], thread["status"]), ("ongoing", "active"))
        self.assertRegex(thread["review_at"], r"^\d{4}-\d{2}-\d{2}$")
        self.assertIsNotNone(thread["last_nudged_at"])
        self.assertIsNone(thread["snooze_until"])
        self.assertIsNone(thread["feedback"])
        # Planned moves in window order; sent moves as history.
        self.assertEqual([m["kind"] for m in thread["planned"]], ["ask", "remind"])
        ask = thread["planned"][0]
        self.assertEqual((ask["brief"], ask["why"]), ("Ask which week", "dates are open"))
        self.assertRegex(ask["not_before"], r"^\d{4}-\d{2}-\d{2}$")
        self.assertEqual(thread["sent"], [{
            "id": move_id, "kind": "check_in", "brief": "Ask how booking went",
            "why": "booked last week", "not_before": day(sent_move.not_before),
            "expires": day(sent_move.expires),
            "sent": today, "outcome": ""}])
        # Just nudged: the thread rests for the rest of the day.
        self.assertIsNone(data["next_move"])
        self.assertEqual(data["due_moves"], 0)

    def test_next_move_is_soonest_due_on_active_unsnoozed_thread(self):
        later = self._insert_thread("Later thread", moves=[self._move(end=9 * 86400)])
        sooner = self._insert_thread("Sooner thread", moves=[self._move(brief="Soon", end=2 * 86400)])
        self._insert_thread("Future thread", moves=[self._move(start=86400)])
        data = dashboard.profile_data("testp", self.db, 24)
        self.assertEqual(data["due_moves"], 2)
        self.assertEqual(data["next_move"]["thread_id"], sooner)
        self.assertEqual((data["next_move"]["kind"], data["next_move"]["brief"],
                          data["next_move"]["situation"]), ("ask", "Soon", "Sooner thread"))
        # Snoozing it makes the other thread's move next.
        dashboard.execute_action(self.home, "testp", "snooze", thread_id=sooner, days=3)
        data = dashboard.profile_data("testp", self.db, 24)
        self.assertEqual(data["next_move"]["thread_id"], later)

    def test_tick_feedback_action_records_verdict(self):
        self.ledger.record_event({
            "status": "empty", "score": 5, "reason": "weak hook",
            "candidate": "docker disk: Checking Docker container disk usage",
            "candidate_count": 2})
        conn = self.store.connect()
        try:
            event_id = conn.execute(
                "SELECT id FROM tick_events ORDER BY id DESC LIMIT 1"
            ).fetchone()[0]
        finally:
            conn.close()

        result = dashboard.execute_action(
            self.home, "testp", "tick_feedback", event_id=event_id,
            verdict="good_silent", note="correctly ignored")
        self.assertEqual(result["status"], "ok")

        conn = sqlite3.connect(f"file:{self.db}?mode=ro", uri=True)
        try:
            rows = conn.execute(
                "SELECT verdict, note FROM tick_feedback").fetchall()
        finally:
            conn.close()
        self.assertEqual(rows, [("good_silent", "correctly ignored")])

        with self.assertRaises(ValueError):
            dashboard.execute_action(
                self.home, "testp", "tick_feedback", event_id=event_id,
                verdict="maybe")

    def test_recent_event_links_thread_situation(self):
        thread_id = self._insert_thread("Renewing a passport")
        self.ledger.record_event({
            "status": "pushed", "score": 8, "thread_id": thread_id, "move_id": 1,
            "candidate": "ask: Ask which week (Renewing a passport)", "candidate_count": 1,
            "scanned": [{"threads": [thread_id]}], "replanned": {"threads": [1, 2]}})
        self.ledger.record_event({"status": "empty", "detail": "no due moves"})
        data = dashboard.profile_data("testp", self.db, 24)
        pushed, silent = data["events"]["recent"][1], data["events"]["recent"][0]
        self.assertEqual(pushed["thread"], {"id": thread_id, "situation": "Renewing a passport",
                                            "status": "active"})
        self.assertEqual(pushed["move_id"], 1)
        self.assertIsNone(silent["thread"])
        self.assertEqual(data["events"]["threads_updated_total"], 1)
        self.assertEqual(data["events"]["threads_replanned_total"], 2)

    def test_silence_reason_surfaces_as_cause(self):
        self.ledger.record_event({
            "status": "empty", "score": 4,
            "reason": "No candidate cleared the JEV send threshold.",
            "detail": "decision gate held back (score 4/5)",
            "candidate": "hawaii weather: outlook", "candidate_count": 1})
        data = dashboard.profile_data("testp", self.db, 24)
        self.assertEqual(data["events"]["silence_by_cause"],
                         {"No candidate cleared the JEV send threshold.": 1})

    def test_silence_without_reason_falls_back_to_detail(self):
        self.ledger.record_event({
            "status": "empty", "detail": "waiting for spontaneous window (7:22 PM)"})
        data = dashboard.profile_data("testp", self.db, 24)
        self.assertEqual(data["events"]["silence_by_cause"],
                         {"waiting for spontaneous window": 1})

    def test_unknown_action_profile_and_bad_ids_rejected(self):
        thread_id = self._insert_thread()
        with self.assertRaises(ValueError):
            dashboard.execute_action(self.home, "testp", "explode", thread_id=thread_id)
        with self.assertRaises(ValueError):
            dashboard.execute_action(self.home, "nope", "done", thread_id=thread_id)
        for bad in (None, 0, -1, "x", 1.5, True):
            with self.assertRaises(ValueError, msg=repr(bad)):
                dashboard.execute_action(self.home, "testp", "done", thread_id=bad)
        self.assertEqual(self._thread_row(thread_id)[0], "active")
        self.assertEqual(self._feedback(), [])


class DashboardOldSchemaTests(unittest.TestCase):
    """Databases from older plugin versions are read as they are, never migrated."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="pulse-dash-old-"))
        self.db = self.tmp / "home" / "pulse-lite" / "pulse-lite.db"
        self.db.parent.mkdir(parents=True)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_schema_v3_without_threads_reads_cleanly_and_stays_untouched(self):
        conn = sqlite3.connect(str(self.db))
        try:
            conn.executescript("""
                CREATE TABLE items(id INTEGER PRIMARY KEY, kind TEXT, text TEXT, evidence TEXT,
                  due TEXT, explicit INTEGER, session_id TEXT, created_at REAL,
                  status TEXT DEFAULT 'open');
                INSERT INTO items(kind, text, evidence, session_id, created_at)
                  VALUES('commitment', 'old item', 'e', 's1', 1);
                CREATE TABLE feedback(id INTEGER PRIMARY KEY, item_id INTEGER, topic TEXT,
                  kind TEXT, vote TEXT, created_at REAL);
                INSERT INTO feedback(item_id, topic, kind, vote, created_at)
                  VALUES(1, 't', 'commitment', 'meh', 1);
                CREATE TABLE scans(session_id TEXT PRIMARY KEY, scanned_at REAL,
                  items_found INTEGER);
                CREATE TABLE dirty(session_id TEXT PRIMARY KEY, ended_at REAL);
                CREATE TABLE tick_events(id INTEGER PRIMARY KEY, ts REAL, day TEXT,
                  source TEXT, status TEXT, detail TEXT, score REAL, reason TEXT,
                  scanned_count INTEGER, items_found INTEGER, candidate_count INTEGER,
                  item_ids TEXT, channel TEXT);
                PRAGMA user_version = 3;
            """)
            conn.execute("INSERT INTO tick_events(ts, day, source, status, detail, score,"
                         " reason, scanned_count, items_found, candidate_count, item_ids,"
                         " channel) VALUES(?, '', 'tick', 'empty', 'no candidates', NULL,"
                         " '', 1, 2, 0, '[1]', '')", (time.time(),))
            conn.commit()
        finally:
            conn.close()
        before = self.db.read_bytes()

        data = dashboard.profile_data("default", self.db, 24)
        self.assertNotIn("error", data)
        self.assertEqual((data["threads"], data["threads_by_status"], data["next_move"]),
                         ([], {}, None))
        event = data["events"]["recent"][0]
        self.assertEqual((event["thread_id"], event["move_id"], event["replanned"],
                          event["message"], event["thread"]), (None, None, 0, "", None))
        self.assertEqual(data["events"]["threads_updated_total"], 2)
        self.assertEqual(self.db.read_bytes(), before)


class DashboardHTTPAndLedgerTests(_PluginFixture, unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="pulse-dash-http-"))
        self.home = self.tmp / "home"
        self.profile_home = self.home / "profiles" / "testp"
        _make_profile_plugin(self.profile_home)
        self.db = self.profile_home / "pulse-lite" / "pulse-lite.db"
        self.db.parent.mkdir(parents=True, exist_ok=True)
        self._load_plugin()

    def tearDown(self):
        self.runtime.CTX = None
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _post_action(self, server, body: dict) -> tuple[int, dict]:
        port = server.server_address[1]
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/action",
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            with err:
                return err.code, json.loads(err.read().decode("utf-8"))

    def _start_server(self):
        class TestHandler(dashboard.Handler):
            home = self.home
            def log_message(self, fmt, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), TestHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        return server, thread

    def test_http_failed_actions_and_stale_ids_return_non_200(self):
        open_id = self._insert_thread("Open thread")
        closed_id = self._insert_thread("Closed thread", status="closed", moves=[])
        missing_id = closed_id + 9999
        server, thread = self._start_server()
        try:
            # Stale / missing IDs return 404 ok:false across every thread action
            for action, extra in (
                ("done", {"thread_id": closed_id}),
                ("stop", {"thread_id": missing_id}),
                ("snooze", {"thread_id": closed_id, "days": 3}),
                ("snooze", {"thread_id": missing_id, "days": 3}),
                ("meh", {"thread_id": closed_id}),
                ("liked", {"thread_id": missing_id}),
            ):
                code, payload = self._post_action(
                    server, {"profile": "testp", "action": action, **extra}
                )
                self.assertEqual(code, 404, (action, extra, payload))
                self.assertFalse(payload["ok"])
                self.assertEqual(payload["status"], "not_found")

            for bad in ({"thread_id": open_id + 0.5}, {"thread_id": "abc"}, {}):
                code, payload = self._post_action(
                    server, {"profile": "testp", "action": "done", **bad})
                self.assertEqual(code, 400, bad)
                self.assertFalse(payload["ok"])

            # Stale or rejected actions must not write any feedback rows
            self.assertEqual(self._feedback(), [])

            # Valid action succeeds with 200 ok:true, second click is stale 404
            code1, p1 = self._post_action(
                server, {"profile": "testp", "action": "done", "thread_id": open_id}
            )
            self.assertEqual(code1, 200)
            self.assertTrue(p1["ok"])
            self.assertEqual(p1["result"]["thread_id"], open_id)
            code2, p2 = self._post_action(
                server, {"profile": "testp", "action": "done", "thread_id": open_id}
            )
            self.assertEqual(code2, 404)
            self.assertFalse(p2["ok"])

            # store_error maps to HTTP 500 ok:false
            for name, action in (("close", "stop"), ("vote", "liked"), ("snooze", "snooze")):
                with patch.object(self.threads, name,
                                  return_value={"status": "store_error", "error": "locked"}):
                    code_err, p_err = self._post_action(
                        server, {"profile": "testp", "action": action, "thread_id": open_id})
                self.assertEqual(code_err, 500, action)
                self.assertFalse(p_err["ok"])
                self.assertEqual(p_err["status"], "store_error")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_done_rolls_back_when_recording_feedback_fails(self):
        thread_id = self._insert_thread()
        conn = self.store.connect()
        try:
            conn.execute("CREATE TRIGGER reject_feedback BEFORE INSERT ON feedback"
                         " BEGIN SELECT RAISE(ABORT, 'feedback write failed'); END")
        finally:
            conn.close()

        with self.assertRaises(dashboard.ActionError) as action:
            dashboard.execute_action(self.home, "testp", "done", thread_id=thread_id)
        self.assertEqual(action.exception.http_status, 500)
        self.assertEqual(self._thread_row(thread_id)[0], "active")

    def test_manual_nudge_not_live_and_failures_are_unsent_with_retained_metadata(self):
        thread_id = self._insert_thread("Renewing a passport")
        self.host.set_home("agent:testp:local:dm:s1")
        digest = {
            "status": "ok", "count": 1, "text": "Hey, did you renew your passport?",
            "thread_id": thread_id, "move_id": 1, "score": 8,
            "reason": "due soon", "candidate_count": 2,
            "candidate": "remind: Renew passport this week (Renewing a passport)",
        }
        # Manual not_live (ctx present, injection unavailable/offline)
        self.runtime.CTX = types.SimpleNamespace(inject_message=lambda *a, **kw: False)
        with patch.object(self.engine, "compose", return_value=digest):
            res = self._do_nudge()
        self.assertEqual(res["status"], "not_live")

        # Manual no_ctx failure
        self.runtime.CTX = None
        with patch.object(self.engine, "compose", return_value=digest):
            res_no_ctx = self._do_nudge()
        self.assertEqual(res_no_ctx["status"], "no_ctx")

        # Manual permission_denied failure
        self.runtime.CTX = types.SimpleNamespace(
            inject_message=lambda *a, **kw: False,
            _gateway_injection_allowed=lambda: False,
        )
        with patch.object(self.engine, "compose", return_value=digest):
            res_perm = self._do_nudge()
        self.assertEqual(res_perm["status"], "permission_denied")

        # Inspect tick_events directly
        conn = self.store.connect()
        try:
            rows = conn.execute(
                "SELECT id, source, status, channel, message, candidate, score, reason"
                " FROM tick_events ORDER BY id"
            ).fetchall()
        finally:
            conn.close()
        self.assertEqual(len(rows), 3)
        for ev_id, src, st, ch, msg, cand, score, reason in rows:
            self.assertEqual(src, "nudge")
            self.assertEqual(ch, "")  # never records channel=fallback
            if st == "no_ctx":
                # no_ctx is decided before composing, so nothing was drafted.
                self.assertEqual((msg, cand, score, reason), ("", "", None, ""))
            else:
                self.assertEqual(msg, "Hey, did you renew your passport?")
                self.assertEqual(cand, "remind: Renew passport this week (Renewing a passport)")
                self.assertEqual(score, 8.0)
                self.assertEqual(reason, "due soon")
            # Eligible verdicts reject sent verdicts on unsent manual failures
            rejected = self.ledger.record_feedback(ev_id, "worth_it")
            self.assertEqual(rejected["status"], "ineligible_verdict")
            rejected2 = self.ledger.record_feedback(ev_id, "not_worth_it")
            self.assertEqual(rejected2["status"], "ineligible_verdict")
            ok = self.ledger.record_feedback(ev_id, "good_silent", note="offline")
            self.assertEqual(ok["status"], "ok")

        # Dashboard profile_data classifies them as unsent, not confirmed/handoff
        data = dashboard.profile_data("testp", self.db, 24)
        self.assertEqual(data["events"]["confirmed_sent"], 0)
        self.assertEqual(data["events"]["fallback_handoffs"], 0)
        for ev in data["events"]["recent"]:
            self.assertEqual(ev["delivery_state"], "unsent")
            if ev["status"] != "no_ctx":
                self.assertEqual(ev["thread"]["situation"], "Renewing a passport")
            self.assertEqual(ev["eligible_verdicts"], ["good_silent", "should_have_spoken"])

        self.runtime.CTX = types.SimpleNamespace(inject_message=lambda *a, **kw: True)
        with patch.object(self.engine, "compose", return_value=digest):
            self.assertEqual(self._do_nudge()["status"], "deferred")
        unverified = dashboard.profile_data("testp", self.db, 24)["events"]["recent"][0]
        self.assertEqual(unverified["delivery_state"], "unverified")
        self.assertEqual(unverified["eligible_verdicts"], [])

    def test_scheduled_fallback_handoff_distinguished_from_confirmed(self):
        thread_id = self._insert_thread("Choosing studio monitors")
        with self.store.opened() as conn:
            move_id = conn.execute("SELECT id FROM moves WHERE thread_id=?",
                                   (thread_id,)).fetchone()[0]
        digest = {
            "status": "ok", "count": 1, "text": "Checking on those studio monitors.",
            "thread_id": thread_id, "move_id": move_id, "score": 8,
            "reason": "timely", "candidate_count": 1,
            "candidate": "offer: Compare monitor stands (Choosing studio monitors)",
        }
        self.host.set_home("agent:testp:local:dm:s1")
        now_dt = datetime(2026, 12, 8, 12, 0, tzinfo=ZoneInfo("America/Chicago"))
        settings = self.config.Settings(allow_bot_chat_fallback=True, spontaneous_jitter=False)
        Outcome = self.host.InjectionOutcome
        with patch.object(self.clock, "now", return_value=now_dt), \
                patch.object(self.engine, "compose", return_value=digest):
            tick_handoff = self.engine.tick(
                settings, inject=lambda _t: Outcome.UNAVAILABLE)
            tick_confirmed = self.engine.tick(
                settings, inject=lambda _t: Outcome.DELIVERED)
        self.assertEqual(tick_handoff["status"], "not_live")
        self.assertEqual(tick_handoff["digest"], "Checking on those studio monitors.")
        self.assertEqual(tick_handoff["channel"], "fallback")
        self.assertEqual(tick_confirmed["status"], "delivered")
        self.assertEqual(tick_confirmed["channel"], "home")

        conn = self.store.connect()
        try:
            events = conn.execute(
                "SELECT id, source, status, channel FROM tick_events ORDER BY id"
            ).fetchall()
        finally:
            conn.close()

        handoff_id, confirmed_id = [e[0] for e in events]
        self.assertEqual(events[0][1:], ("tick", "not_live", "fallback"))
        self.assertEqual(events[1][1:], ("tick", "delivered", "home"))

        # Handoffs have no confirmed outcome to label.
        self.assertEqual(
            self.ledger.record_feedback(confirmed_id, "good_silent")["status"],
            "ineligible_verdict",
        )
        self.assertEqual(
            self.ledger.record_feedback(confirmed_id, "worth_it")["status"],
            "ok",
        )
        self.assertEqual(
            self.ledger.record_feedback(handoff_id, "worth_it")["status"],
            "ineligible_verdict",
        )
        self.assertEqual(
            self.ledger.record_feedback(handoff_id, "good_silent")["status"],
            "ineligible_verdict",
        )

        # Dashboard & funnel distinguish confirmed vs fallback_handoff
        data = dashboard.profile_data("testp", self.db, 24)
        ev = data["events"]
        self.assertEqual(ev["confirmed_sent"], 1)
        self.assertEqual(ev["fallback_handoffs"], 1)
        self.assertEqual(ev["by_outcome"]["delivered"], 1)
        self.assertEqual(ev["by_outcome"]["fallback_handoff"], 1)
        by_id = {e["id"]: e for e in ev["recent"]}
        self.assertEqual(by_id[confirmed_id]["delivery_state"], "confirmed")
        self.assertEqual(by_id[handoff_id]["delivery_state"], "fallback_handoff")
        self.assertEqual(by_id[handoff_id]["eligible_verdicts"], [])
        # The confirmed send is recorded on the move and starts the thread's cooldown.
        self.assertEqual(by_id[confirmed_id]["thread"]["situation"], "Choosing studio monitors")
        thread = data["threads"][0]
        self.assertEqual((thread["planned"], [m["id"] for m in thread["sent"]]), ([], [move_id]))
        self.assertIsNotNone(thread["last_nudged_at"])

        funnel = self.ledger.funnel(hours=24)
        self.assertEqual(funnel["confirmed_sent"], 1)
        self.assertEqual(funnel["fallback_handoffs"], 1)

        # Rendered HTML/JS no longer lumps all not_live into sent or "used fallback"
        html = dashboard.render_page().decode("utf-8")
        self.assertNotIn('["delivered", "pushed", "not_live"]', html)
        self.assertIn("handed off to fallback", html)
        self.assertIn("Chat wasn't open — not sent", html)

    def test_legacy_manual_not_live_row_with_fallback_channel_stays_unsent(self):
        # Databases from before schema v2 hold manual not_live rows that wrongly
        # recorded channel='fallback'. A manual nudge never hands off to Bot
        # Chat, so the upgrade clears that channel and the row stays unsent.
        conn = self.store.connect()
        try:
            legacy_manual_id = conn.execute(
                "INSERT INTO tick_events(ts, day, source, status, detail, channel,"
                " message, candidate) VALUES(?, '2026-12-08', 'nudge', 'not_live',"
                " 'legacy manual', 'fallback', 'draft text', 'cand')",
                (time.time(),),
            ).lastrowid
            conn.execute("PRAGMA user_version = 1")  # simulate a pre-v2 database
            conn.commit()
        finally:
            conn.close()
        self.store.connect().close()  # the upgrade runs on the next connection

        self.assertEqual(
            self.ledger.record_feedback(legacy_manual_id, "worth_it")["status"],
            "ineligible_verdict",
        )
        self.assertEqual(
            self.ledger.record_feedback(legacy_manual_id, "should_have_spoken")["status"],
            "ok",
        )
        ev = dashboard.profile_data("testp", self.db, 24)["events"]
        self.assertEqual(ev["fallback_handoffs"], 0)
        self.assertEqual(ev["by_outcome"]["not_live"], 1)
        by_id = {e["id"]: e for e in ev["recent"]}
        self.assertEqual(by_id[legacy_manual_id]["delivery_state"], "unsent")
        self.assertEqual(self.ledger.funnel(hours=24)["fallback_handoffs"], 0)

    def test_feedback_export_survives_prune_keeps_window_and_legacy_orphans(self):
        now = time.time()
        old_ts = now - 40 * 86400
        conn = self.store.connect()
        try:
            # 1) Old labeled event (should survive prune and stay out of recent windows)
            cur1 = conn.execute(
                "INSERT INTO tick_events(ts, day, source, status, detail, score,"
                " reason, channel, message, candidate)"
                " VALUES(?, '2026-10-20', 'tick', 'delivered', 'ok', 9,"
                " 'great timing', 'home', 'Old sent message', 'old topic: text')",
                (old_ts,),
            )
            old_labeled_id = cur1.lastrowid
            # 2) Old unlabeled event (should be deleted by prune)
            cur2 = conn.execute(
                "INSERT INTO tick_events(ts, day, source, status, detail, channel)"
                " VALUES(?, '2026-10-20', 'tick', 'empty', 'stale silent', '')",
                (old_ts,),
            )
            old_unlabeled_id = cur2.lastrowid
            # 3) Existing orphaned feedback row (from pre-fix pruning; event_id missing)
            conn.execute(
                "INSERT INTO tick_feedback(event_id, verdict, note, created_at)"
                " VALUES(?, 'not_worth_it', 'pre-fix orphan', ?)",
                (999999, old_ts),
            )
            conn.commit()
        finally:
            conn.close()

        self.assertEqual(
            self.ledger.record_feedback(old_labeled_id, "worth_it", note="timely")["status"],
            "ok",
        )

        # Run routine 30-day prune
        self._prune(now)
        conn = self.store.connect()
        try:
            remaining_ids = {
                r[0] for r in conn.execute("SELECT id FROM tick_events").fetchall()
            }
        finally:
            conn.close()

        self.assertIn(old_labeled_id, remaining_ids)
        self.assertNotIn(old_unlabeled_id, remaining_ids)

        # Recent window semantics: 30d window excludes the 40d-old retained event
        self.assertEqual(self.ledger.funnel(hours=24 * 30)["total_ticks"], 0)
        self.assertEqual(dashboard.profile_data("testp", self.db, 24 * 30)["events"]["total"], 0)

        # Both the surviving labeled event AND the pre-fix orphan export cleanly
        exported = self.ledger.feedback_list(limit=10)
        self.assertEqual(len(exported), 2)
        by_ev = {row["event_id"]: row for row in exported}
        self.assertEqual(by_ev[old_labeled_id]["verdict"], "worth_it")
        self.assertEqual(by_ev[old_labeled_id]["message"], "Old sent message")
        self.assertEqual(by_ev[old_labeled_id]["candidate"], "old topic: text")
        self.assertEqual(by_ev[old_labeled_id]["score"], 9.0)
        self.assertTrue(by_ev[old_labeled_id]["event_available"])
        self.assertEqual(by_ev[999999]["verdict"], "not_worth_it")
        self.assertEqual(by_ev[999999]["note"], "pre-fix orphan")
        self.assertFalse(by_ev[999999]["event_available"])

    def test_tick_feedback_migration_and_concurrent_prune_label_serialization(self):
        # Simulate a pre-existing database with feedback and no event lookup index.
        raw = sqlite3.connect(str(self.db))
        try:
            raw.execute("DROP TABLE IF EXISTS tick_feedback")
            raw.execute(
                "CREATE TABLE tick_feedback("
                " id INTEGER PRIMARY KEY AUTOINCREMENT,"
                " event_id INTEGER NOT NULL,"
                " verdict TEXT NOT NULL,"
                " note TEXT NOT NULL DEFAULT '',"
                " created_at REAL NOT NULL)"
            )
            raw.execute(
                "INSERT INTO tick_feedback(event_id, verdict, note, created_at)"
                " VALUES(77777, 'good_silent', 'legacy row', 100.0)"
            )
            raw.commit()
        finally:
            raw.close()

        now = time.time()
        old_ts = now - 40 * 86400
        conn = self.store.connect()
        try:
            indexes = {r[1] for r in conn.execute("PRAGMA index_list(tick_feedback)")}
            self.assertIn("idx_tick_feedback_event_id", indexes)
            cur_a = conn.execute(
                "INSERT INTO tick_events(ts, day, source, status, detail, channel, message, candidate)"
                " VALUES(?, '2026-10-20', 'tick', 'empty', 'old silent', '', '', 'topic A')",
                (old_ts,),
            )
            ev_prune_first = cur_a.lastrowid
            conn.commit()
        finally:
            conn.close()

        # Case 1: prune holds BEGIN IMMEDIATE first -> record_tick_feedback blocks then sees not_found (no orphan!)
        prune_conn = self.store.connect()
        prune_conn.execute("BEGIN IMMEDIATE")
        result_box = {}
        t1 = threading.Thread(
            target=lambda: result_box.update(
                {"res": self.ledger.record_feedback(ev_prune_first, "good_silent")}
            )
        )
        t1.start()
        time.sleep(0.05)  # allow t1 to hit BEGIN IMMEDIATE wait
        self.assertEqual(result_box, {})
        self.pacing.prune(prune_conn, now)  # caller owns the transaction
        prune_conn.commit()
        prune_conn.close()
        t1.join(timeout=5)
        self.assertEqual(result_box["res"]["status"], "not_found")

        # Case 2: label transaction holds BEGIN IMMEDIATE first -> prune blocks, then preserves ev_label_first
        conn = self.store.connect()
        try:
            cur_b = conn.execute(
                "INSERT INTO tick_events(ts, day, source, status, detail, channel, message, candidate)"
                " VALUES(?, '2026-10-20', 'tick', 'empty', 'old silent', '', '', 'topic B')",
                (old_ts,),
            )
            ev_label_first = cur_b.lastrowid
            conn.commit()
        finally:
            conn.close()

        label_conn = self.store.connect()
        label_conn.execute("BEGIN IMMEDIATE")
        label_conn.execute(
            "INSERT INTO tick_feedback(event_id, verdict, note, created_at)"
            " VALUES(?, 'should_have_spoken', '', ?)",
            (ev_label_first, now),
        )
        prune_done = threading.Event()

        def _run_prune():
            try:
                self._prune(now)
            finally:
                prune_done.set()

        t2 = threading.Thread(target=_run_prune)
        t2.start()
        time.sleep(0.05)  # allow t2 to hit BEGIN IMMEDIATE wait
        self.assertFalse(prune_done.is_set())
        label_conn.commit()
        label_conn.close()
        t2.join(timeout=5)
        self.assertTrue(prune_done.is_set())

        exported = self.ledger.feedback_list(limit=10)
        by_ev = {r["event_id"]: r for r in exported}
        self.assertNotIn(ev_prune_first, by_ev)
        self.assertIn(ev_label_first, by_ev)
        self.assertEqual(by_ev[ev_label_first]["candidate"], "topic B")
        self.assertIn(77777, by_ev)
        self.assertEqual(by_ev[77777]["note"], "legacy row")

    def test_dashboard_exposes_tabs_filters_and_expanded_windows(self):
        for idx in range(20):
            self._insert_thread(f"situation-{idx}", moves=[
                self._move(("ask", "offer", "remind", "check_in")[idx % 4])])
        for idx in range(50):
            self.ledger.record_event({
                "status": "empty", "score": 3 + (idx % 5),
                "reason": f"reason-{idx}", "candidate": f"ask: brief-{idx} (situation)",
                "candidate_count": 1,
            })

        data = dashboard.profile_data("testp", self.db, 24)
        self.assertEqual(len(data["threads"]), 20)
        self.assertEqual(len(data["events"]["recent"]), 50)

        html = dashboard.render_page().decode("utf-8")
        for needle in (
            'role="tablist"',
            '["goals", "Goals"',
            '["feed", "Feed"',
            "renderGoalsTab",
            "renderFeedTab",
            "Overview",
            '["threads", "Threads"',
            "Recent activity",
            "threadSearch",
            "data-thread-status",
            "data-move-kind",
            "data-jump-kind",
            "thread_id: Number(id)",
            "actSearch",
            "actVerdictFilter",
            "actSourceFilter",
            "actScoreFilter",
            "data-act-outcome",
            "data-profile-tab",
        ):
            self.assertIn(needle, html)
        for gone in ("Tracked items", "open_items", "item_id", "data-jump-topic", "items_found_total"):
            self.assertNotIn(gone, html)

        snapshot = dashboard.render_page({"generated_at": time.time(),
                                          "home": str(self.home),
                                          "hours": 24,
                                          "profiles": [data]}).decode("utf-8")
        self.assertIn("window.__PULSE_DATA__ =", snapshot)
        self.assertIn("situation-19", snapshot)


if __name__ == "__main__":
    unittest.main()

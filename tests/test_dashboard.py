"""Tests for dashboard.py item actions (Done/Snooze/Meh/Liked).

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
        for name in ("clock", "config", "engine", "host", "items", "ledger",
                     "pacing", "runtime", "store"):
            setattr(self, name, importlib.import_module(f"{self.pkg.__name__}.core.{name}"))

    def _do_nudge(self):
        """The manual nudge as the tool/slash path wires it (runtime CTX)."""
        return self.engine.nudge(self.config.Settings(), inject=self.runtime.injector())

    def _prune(self, now):
        with self.store.transaction() as conn:
            self.pacing.prune(conn, now)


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

    def _insert_item(self, topic="acoustic panels"):
        conn = self.store.connect()
        try:
            cur = conn.execute(
                "INSERT INTO items(kind, topic, text, evidence, due, explicit,"
                " session_id, created_at) VALUES('commitment', ?, 't', 'e',"
                " NULL, 1, 's1', ?)",
                (topic, time.time()),
            )
            conn.commit()
            return cur.lastrowid
        finally:
            conn.close()

    def _row(self, item_id):
        conn = sqlite3.connect(f"file:{self.db}?mode=ro", uri=True)
        try:
            return conn.execute(
                "SELECT status, snooze_until FROM items WHERE id=?",
                (item_id,)).fetchone()
        finally:
            conn.close()

    def _feedback(self):
        conn = sqlite3.connect(f"file:{self.db}?mode=ro", uri=True)
        try:
            return conn.execute(
                "SELECT vote, topic FROM feedback ORDER BY id").fetchall()
        finally:
            conn.close()

    def test_done_closes_item_and_records_feedback(self):
        item_id = self._insert_item()
        result = dashboard.execute_action(self.home, "testp", "done",
                                          item_id=item_id)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(self._row(item_id)[0], "done")
        self.assertEqual(self._feedback(), [("done", "acoustic panels")])

    def test_snooze_sets_until_and_records_feedback(self):
        item_id = self._insert_item()
        before = time.time()
        result = dashboard.execute_action(self.home, "testp", "snooze",
                                          item_id=item_id, days=7)
        self.assertEqual(result["status"], "ok")
        status, snooze_until = self._row(item_id)
        self.assertEqual(status, "open")
        self.assertGreater(snooze_until, before + 6 * 86400)
        self.assertEqual(self._feedback(), [("snooze", "acoustic panels")])

    def test_meh_resolves_topic_from_item(self):
        item_id = self._insert_item(topic="crypto prices")
        result = dashboard.execute_action(self.home, "testp", "meh",
                                          item_id=item_id)
        self.assertEqual(result["topic"], "crypto prices")
        self.assertEqual(self._row(item_id)[0], "open")  # vote only: stays open
        self.assertEqual(self._feedback(), [("meh", "crypto prices")])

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

    def test_next_candidate_is_newest_unsnoozed_item(self):
        self._insert_item(topic="older topic")
        newest = self._insert_item(topic="newer topic")
        data = dashboard.profile_data("testp", self.db, 24)
        self.assertEqual(data["next_candidate"]["topic"], "newer topic")
        # Snoozing the newest makes the older one the would-be candidate.
        dashboard.execute_action(self.home, "testp", "snooze",
                                 item_id=newest, days=3)
        data = dashboard.profile_data("testp", self.db, 24)
        self.assertEqual(data["next_candidate"]["topic"], "older topic")

    def test_recent_event_resolves_item_ids_to_item_text(self):
        item_id = self._insert_item(topic="passport renewal")
        self.ledger.record_event({
            "status": "pushed", "score": 8, "item_ids": [item_id],
            "candidate_count": 1})
        conn = self.store.connect()
        try:
            event_id = conn.execute(
                "SELECT id FROM tick_events ORDER BY id DESC LIMIT 1"
            ).fetchone()[0]
        finally:
            conn.close()
        data = dashboard.profile_data("testp", self.db, 24)
        recent = {e["id"]: e for e in data["events"]["recent"]}
        event = recent[event_id]
        self.assertEqual(event["message"], "")  # pre-message-column style row
        self.assertEqual(len(event["items"]), 1)
        self.assertEqual(event["items"][0]["id"], item_id)
        self.assertEqual(event["items"][0]["topic"], "passport renewal")
        self.assertEqual(event["items"][0]["text"], "t")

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

    def test_unknown_action_and_profile_rejected(self):
        item_id = self._insert_item()
        with self.assertRaises(ValueError):
            dashboard.execute_action(self.home, "testp", "explode",
                                     item_id=item_id)
        with self.assertRaises(ValueError):
            dashboard.execute_action(self.home, "nope", "done",
                                     item_id=item_id)
        with self.assertRaises(ValueError):
            dashboard.execute_action(self.home, "testp", "done")  # no item_id
        self.assertEqual(self._row(item_id)[0], "open")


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

    def _insert_item(self, topic="acoustic panels", status="open"):
        conn = self.store.connect()
        try:
            cur = conn.execute(
                "INSERT INTO items(kind, topic, text, evidence, due, explicit,"
                " session_id, created_at, status) VALUES('commitment', ?, 't',"
                " 'e', NULL, 1, 's1', ?, ?)",
                (topic, time.time(), status),
            )
            conn.commit()
            return cur.lastrowid
        finally:
            conn.close()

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
        open_id = self._insert_item(topic="rust")
        closed_id = self._insert_item(topic="closed topic", status="done")
        missing_id = closed_id + 9999
        server, thread = self._start_server()
        try:
            # Stale / missing IDs return 404 ok:false across done, snooze, meh, liked
            for action, extra in (
                ("done", {"item_id": closed_id}),
                ("done", {"item_id": missing_id}),
                ("snooze", {"item_id": closed_id, "days": 3}),
                ("snooze", {"item_id": missing_id, "days": 3}),
                ("meh", {"item_id": closed_id, "topic": "closed topic"}),
                ("liked", {"item_id": missing_id, "topic": "rust"}),
            ):
                code, payload = self._post_action(
                    server, {"profile": "testp", "action": action, **extra}
                )
                self.assertEqual(code, 404, (action, extra, payload))
                self.assertFalse(payload["ok"])
                self.assertEqual(payload["status"], "not_found")

            invalid_id_code, invalid_id = self._post_action(
                server, {"profile": "testp", "action": "done", "item_id": open_id + 0.5}
            )
            self.assertEqual(invalid_id_code, 400)
            self.assertFalse(invalid_id["ok"])

            # Stale vote must not write any feedback rows
            conn = sqlite3.connect(f"file:{self.db}?mode=ro", uri=True)
            try:
                self.assertEqual(
                    conn.execute("SELECT COUNT(*) FROM feedback").fetchone()[0], 0
                )
            finally:
                conn.close()

            # Valid action succeeds with 200 ok:true, second click is stale 404
            code1, p1 = self._post_action(
                server, {"profile": "testp", "action": "done", "item_id": open_id}
            )
            self.assertEqual(code1, 200)
            self.assertTrue(p1["ok"])
            code2, p2 = self._post_action(
                server, {"profile": "testp", "action": "done", "item_id": open_id}
            )
            self.assertEqual(code2, 404)
            self.assertFalse(p2["ok"])

            # store_error maps to HTTP 500 ok:false
            with patch.object(
                self.items, "close_item",
                return_value={"status": "store_error", "error": "disk full"},
            ):
                code_err, p_err = self._post_action(
                    server, {"profile": "testp", "action": "done", "item_id": open_id}
                )
            self.assertEqual(code_err, 500)
            self.assertFalse(p_err["ok"])
            self.assertEqual(p_err["status"], "store_error")

            with patch.object(
                self.items, "record_vote",
                return_value={"status": "store_error", "error": "locked"},
            ):
                code_v, p_v = self._post_action(
                    server, {"profile": "testp", "action": "liked", "topic": "rust"}
                )
            self.assertEqual(code_v, 500)
            self.assertFalse(p_v["ok"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_done_rolls_back_when_recording_feedback_fails(self):
        item_id = self._insert_item()
        conn = self.store.connect()
        try:
            conn.execute("CREATE TRIGGER reject_feedback BEFORE INSERT ON feedback"
                         " BEGIN SELECT RAISE(ABORT, 'feedback write failed'); END")
        finally:
            conn.close()

        with self.assertRaises(dashboard.ActionError) as action:
            dashboard.execute_action(self.home, "testp", "done", item_id=item_id)
        self.assertEqual(action.exception.http_status, 500)
        self.assertEqual(self.items.recent_items()[0]["id"], item_id)

    def test_manual_nudge_not_live_and_failures_are_unsent_with_retained_metadata(self):
        item_id = self._insert_item(topic="passport renewal")
        self.items.set_home("agent:testp:local:dm:s1")
        digest = {
            "status": "ok", "count": 1, "text": "Hey, did you renew your passport?",
            "item_ids": [item_id], "signal_key": "", "score": 8,
            "reason": "due soon", "candidate_count": 2,
            "candidate": "passport renewal: Renew passport this week",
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
                self.assertEqual(cand, "passport renewal: Renew passport this week")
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
            self.assertEqual(ev["eligible_verdicts"], ["good_silent", "should_have_spoken"])

        self.runtime.CTX = types.SimpleNamespace(inject_message=lambda *a, **kw: True)
        with patch.object(self.engine, "compose", return_value=digest):
            self.assertEqual(self._do_nudge()["status"], "deferred")
        unverified = dashboard.profile_data("testp", self.db, 24)["events"]["recent"][0]
        self.assertEqual(unverified["delivery_state"], "unverified")
        self.assertEqual(unverified["eligible_verdicts"], [])

    def test_scheduled_fallback_handoff_distinguished_from_confirmed(self):
        item_id = self._insert_item(topic="studio monitors")
        digest = {
            "status": "ok", "count": 1, "text": "Checking on those studio monitors.",
            "item_ids": [item_id], "signal_key": "", "score": 8,
            "reason": "timely", "candidate_count": 1,
            "candidate": "studio monitors: Compare monitor stands",
        }
        self.items.set_home("agent:testp:local:dm:s1")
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
            self._insert_item(topic=f"topic-{idx % 4}")
        for idx in range(50):
            self.ledger.record_event({
                "status": "empty", "score": 3 + (idx % 5),
                "reason": f"reason-{idx}", "candidate": f"topic-{idx % 4}: item",
                "candidate_count": 1,
            })

        data = dashboard.profile_data("testp", self.db, 24)
        self.assertEqual(len(data["open_items"]), 20)
        self.assertEqual(len(data["events"]["recent"]), 50)

        html = dashboard.render_page().decode("utf-8")
        for needle in (
            'role="tablist"',
            "Overview",
            "Tracked items",
            "Recent activity",
            "itemSearch",
            "itemTopicFilter",
            "data-item-kind",
            "data-item-state",
            "actSearch",
            "actVerdictFilter",
            "actSourceFilter",
            "actScoreFilter",
            "data-act-outcome",
            "data-profile-tab",
        ):
            self.assertIn(needle, html)

        snapshot = dashboard.render_page({"generated_at": time.time(),
                                          "home": str(self.home),
                                          "hours": 24,
                                          "profiles": [data]}).decode("utf-8")
        self.assertIn("window.__PULSE_DATA__ =", snapshot)
        self.assertIn("Tracked items", snapshot)


if __name__ == "__main__":
    unittest.main()

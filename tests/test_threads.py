"""Threads and moves: plan parsing, storage, due moves, sweeps, re-plans,
the v4 migration, and how the gate treats tool moves and signals."""
from __future__ import annotations

import importlib
import importlib.util
import json
import os
import sqlite3
import sys
import tempfile
import time
import types
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
PKG_NAME = "pulse_lite_under_test"


def _load_package():
    if PKG_NAME in sys.modules:
        return sys.modules[PKG_NAME]
    spec = importlib.util.spec_from_file_location(
        PKG_NAME, ROOT / "__init__.py", submodule_search_locations=[str(ROOT)])
    module = importlib.util.module_from_spec(spec)
    sys.modules[PKG_NAME] = module
    spec.loader.exec_module(module)
    return module


_load_package()


def _core(name):
    return importlib.import_module(f"{PKG_NAME}.core.{name}")


clock = _core("clock")
gate = _core("gate")
planner = _core("planner")
signals = _core("signals")
store = _core("store")
threads = _core("threads")
runtime = _core("runtime")

CHICAGO = ZoneInfo("America/Chicago")
DAY = 86400


def reply(payload):
    return json.dumps(payload)


class FakeLLM:
    """Stub `agent.auxiliary_client.call_llm` with canned replies."""

    def __init__(self, *replies):
        self.replies = list(replies)
        self.prompts = []

    def __enter__(self):
        mod = types.ModuleType("agent.auxiliary_client")
        mod.call_llm = self._call
        self._patch = patch.dict(sys.modules, {"agent": types.ModuleType("agent"),
                                               "agent.auxiliary_client": mod})
        self._patch.start()
        return self

    def __exit__(self, *exc):
        self._patch.stop()

    def _call(self, task=None, messages=None, **_kw):
        self.prompts.append(messages[0]["content"])
        content = self.replies.pop(0)
        if isinstance(content, Exception):
            raise content
        return {"choices": [{"message": {"content": content}}]}


class ThreadsTestCase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="pulse-lite-threads-")
        self.addCleanup(tmp.cleanup)
        self.tmp = tmp.name
        for patcher in (patch.dict(os.environ, {"HERMES_HOME": self.tmp}),
                        patch.object(runtime, "CTX", None)):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.now = time.time()

    def conn(self):
        conn = store.connect()
        self.addCleanup(conn.close)
        return conn

    def thread(self, situation="Planning a move.", *, status="active", horizon="none",
               touched_at=None, last_nudged_at=None, review_at=None, snooze_until=0):
        conn = self.conn()
        thread_id = conn.execute(
            "INSERT INTO threads(situation, status, horizon, created_at, updated_at, touched_at,"
            " last_nudged_at, review_at, snooze_until) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (situation, status, horizon, self.now, self.now, touched_at or self.now,
             last_nudged_at, self.now + 7 * DAY if review_at is None else review_at, snooze_until),
        ).lastrowid
        conn.commit()
        return thread_id

    def move(self, thread_id, kind="ask", *, not_before=None, expires=None, state="planned"):
        conn = self.conn()
        move_id = conn.execute(
            "INSERT INTO moves(thread_id, kind, brief, why, not_before, expires,"
            " state, created_at) VALUES(?, ?, ?, 'why', ?, ?, ?, ?)",
            (thread_id, kind, f"{kind} brief", self.now - 60 if not_before is None else not_before,
             self.now + DAY if expires is None else expires, state, self.now),
        ).lastrowid
        conn.commit()
        return move_id

    def moves_of(self, thread_id):
        return self.conn().execute(
            "SELECT kind, state FROM moves WHERE thread_id=? ORDER BY id", (thread_id,)).fetchall()


class TestParsePlan(ThreadsTestCase):
    TRANSCRIPT = "[0] User: We are moving to Denver in March.\n[1] Hermes: Exciting!"
    EVIDENCE = "We are moving to Denver in March."

    def parse(self, payload, *, valid_ids=(), transcript=TRANSCRIPT, raw=None):
        return planner.parse_plan(raw if raw is not None else reply(payload),
                                  valid_ids=set(valid_ids), transcript=transcript, now=self.now)

    def test_fenced_reply_with_a_new_thread_and_moves(self):
        payload = {"threads": [{
            "id": None, "situation": "Moving to Denver.", "known": ["March"],
            "unknown": ["moving date", "", 7], "horizon": "2099-03-01..2099-03-31",
            "review_at": "2099-02-01", "evidence": self.EVIDENCE,
            "moves": [
                {"kind": "ask", "brief": "Ask the exact moving date", "why": "movers book early",
                 "not_before": "2099-01-05", "expires": "2099-01-20"},
                {"kind": "offer", "brief": "Offer to look up Denver rental trends",
                 "expires": "2099-02-01"},
                {"kind": "inform", "brief": "needs a lookup: not a move"},
                {"kind": "nag", "brief": "unknown kind"},
                {"kind": "remind", "brief": "already expired", "expires": "2000-01-01"},
                {"kind": "offer", "brief": "fourth valid move is past the cap"},
            ]}]}
        updates, parsed = self.parse(None, raw="```json\n" + reply(payload) + "\n```")
        self.assertTrue(parsed)
        (update,) = updates
        self.assertIsNone(update.thread_id)
        self.assertEqual(update.evidence, self.EVIDENCE)
        self.assertEqual(update.fields["unknown"], ["moving date"])
        self.assertEqual(update.fields["horizon"], "2099-03-01..2099-03-31")
        self.assertEqual(update.fields["status"], "active")
        self.assertEqual(update.fields["review_at"], clock.parse_local("2099-02-01"))
        self.assertEqual([m.kind for m in update.moves], ["ask", "offer"])
        ask, _offer = update.moves
        self.assertEqual(ask.not_before, clock.parse_local("2099-01-05"))
        self.assertEqual(ask.expires, clock.parse_local("2099-01-21"))  # end of the day given

    def test_threads_must_quote_the_chat_and_name_known_ids(self):
        updates, parsed = self.parse({"threads": [
            {"id": None, "situation": "Invented", "evidence": "never said"},
            {"id": 99, "situation": "Unknown id", "evidence": self.EVIDENCE},
            {"id": "3", "situation": "String id", "evidence": self.EVIDENCE},
            {"id": None, "evidence": self.EVIDENCE},  # a new thread needs a situation
            {"id": 3, "known": ["March"], "evidence": self.EVIDENCE},
            {"id": 3, "known": ["twice"], "evidence": self.EVIDENCE},  # once per reply
        ]}, valid_ids={3})
        self.assertTrue(parsed)
        self.assertEqual([(u.thread_id, u.fields) for u in updates], [(3, {"known": ["March"]})])
        self.assertIsNone(updates[0].moves)  # no "moves" key keeps the planned moves

    def test_invalid_horizons_and_unusable_replies(self):
        for horizon in ("soon", "2099-13-01", "2099-03-31..2099-03-01", "2099-03-01..x"):
            with self.subTest(horizon=horizon):
                updates, _ = self.parse({"threads": [{"id": None, "situation": "s", "horizon": horizon,
                                                      "evidence": self.EVIDENCE}]})
                self.assertNotIn("horizon", updates[0].fields)
        for raw in ("no json here", '{"threads": "nope"}', "[]"):
            with self.subTest(raw=raw):
                self.assertEqual(self.parse(None, raw=raw), ([], False))

    def test_replan_needs_ids_and_always_moves_the_review_forward(self):
        updates, parsed = self.parse({"threads": [
            {"id": None, "situation": "new threads are not allowed in a re-plan"},
            {"id": 5, "status": "closed"},
            {"id": 6, "review_at": "2000-01-01", "moves": []},
        ]}, valid_ids={5, 6}, transcript=None)
        self.assertTrue(parsed)
        closed, cleared = updates
        self.assertEqual(closed.fields["status"], "closed")
        self.assertEqual(closed.fields["closed_reason"], "closed by planner")
        self.assertGreater(closed.fields["review_at"], self.now)
        self.assertGreaterEqual(cleared.fields["review_at"], self.now + 3600)  # past dates clamp
        self.assertEqual(cleared.moves, ())


    def test_title_and_steps_are_parsed_strictly(self):
        (update,), _ = self.parse({"threads": [{
            "id": 4, "title": "  Denver move  ", "evidence": self.EVIDENCE,
            "steps": [{"text": "Book movers", "done": True}, {"text": "Book movers", "done": False},
                      {"text": "Find an apartment", "done": "yes"}, "Pack", {"text": ""}, {"done": True},
                      *({"text": f"step {i}"} for i in range(10))]}]}, valid_ids={4})
        self.assertEqual(update.fields["title"], "Denver move")
        steps = update.fields["steps"]
        self.assertEqual(steps[:2], [{"text": "Book movers", "done": True},
                                     {"text": "Find an apartment", "done": False}])
        self.assertEqual(len(steps), planner.MAX_STEPS)
        (kept,), _ = self.parse({"threads": [{"id": 4, "evidence": self.EVIDENCE, "steps": "none"}]},
                                valid_ids={4})
        self.assertNotIn("steps", kept.fields)  # not a list: the stored steps stay

class TestApplyAndQueries(ThreadsTestCase):
    def update(self, thread_id=None, *, moves=None, evidence="", **fields):
        return threads.ThreadUpdate(thread_id=thread_id, fields=fields, moves=moves, evidence=evidence)

    def mv(self, kind="ask", days=3):
        return threads.Move(kind=kind, brief=f"{kind} it", why="why", not_before=self.now - 60,
                            expires=self.now + days * DAY)

    def test_new_thread_gets_a_default_review_and_new_moves_supersede_planned_only(self):
        conn = self.conn()
        (thread_id,) = threads.apply(conn, [self.update(situation="New", moves=(self.mv(),),
                                                        evidence="quote")],
                                     now=self.now, session_id="s1")
        conn.commit()
        thread = threads.get(conn, thread_id)
        self.assertAlmostEqual(thread["review_at"], self.now + threads.DEFAULT_REVIEW_DAYS * DAY)
        sent = self.move(thread_id, "check_in", state="sent")
        threads.apply(conn, [self.update(thread_id, moves=(self.mv("offer"),))], now=self.now)
        conn.commit()
        self.assertEqual(self.moves_of(thread_id),
                         [("ask", "superseded"), ("check_in", "sent"), ("offer", "planned")])
        self.assertEqual(conn.execute("SELECT state FROM moves WHERE id=?", (sent,)).fetchone()[0], "sent")
        self.assertEqual(conn.execute("SELECT evidence FROM thread_sessions").fetchall(), [("quote",)])

    def test_closing_clears_planned_moves_and_missing_threads_are_skipped(self):
        conn = self.conn()
        thread_id = self.thread()
        self.move(thread_id)
        changed = threads.apply(conn, [self.update(thread_id, status="closed", closed_reason="done",
                                                   moves=(self.mv(),)),
                                       self.update(424242, situation="gone")], now=self.now)
        conn.commit()
        self.assertEqual(changed, [thread_id])
        self.assertEqual(self.moves_of(thread_id), [("ask", "superseded")])

    def test_due_moves_window_snooze_status_and_one_per_thread(self):
        due = self.thread("Due")
        self.move(due, "offer", expires=self.now + 2 * DAY)
        self.move(due, "ask", expires=self.now + DAY)  # expires first: chosen for the thread
        self.move(self.thread("Not yet"), not_before=self.now + DAY)
        self.move(self.thread("Lapsed"), expires=self.now - 1)
        self.move(self.thread("Snoozed", snooze_until=self.now + DAY))
        self.move(self.thread("Resting", status="dormant"))
        found = threads.due_moves(self.conn(), self.now, self.now - 3600)
        self.assertEqual([(m["situation"], m["kind"]) for m in found], [("Due", "ask")])

    def test_closed_threads_are_never_reopened_by_a_plan(self):
        conn = self.conn()
        thread_id = self.thread("Closed while planning", status="closed")
        changed = threads.apply(conn, [threads.ThreadUpdate(thread_id, {"situation": "revived?"},
                                                            evidence="q")],
                                now=self.now, session_id="s1")
        self.assertEqual(changed, [])
        self.assertEqual(threads.get(conn, thread_id)["status"], "closed")

    def test_a_thread_is_messaged_once_a_day_except_for_a_reminder_due_today(self):
        today_start = self.now - 3600
        nudged_today = today_start + 60
        self.move(self.thread("Nudged today", last_nudged_at=nudged_today), "check_in")
        self.move(self.thread("Old reminder", last_nudged_at=nudged_today), "remind",
                  not_before=today_start - DAY)
        self.move(self.thread("Today's reminder", last_nudged_at=nudged_today), "remind",
                  not_before=today_start + 60)
        self.move(self.thread("Nudged yesterday", last_nudged_at=today_start - 60), "check_in")
        found = threads.due_moves(self.conn(), self.now, today_start)
        self.assertCountEqual([m["situation"] for m in found], ["Today's reminder", "Nudged yesterday"])

    def test_mark_sent_rests_the_thread_and_brings_the_review_forward(self):
        conn = self.conn()
        thread_id = self.thread(review_at=self.now + 30 * DAY)
        move_id = self.move(thread_id)
        threads.mark_sent(conn, move_id, now=self.now)
        conn.commit()
        thread = threads.get(conn, thread_id)
        self.assertEqual(thread["last_nudged_at"], self.now)
        self.assertAlmostEqual(thread["review_at"], self.now + threads.POST_SEND_REVIEW_HOURS * 3600)
        self.assertEqual(self.moves_of(thread_id), [("ask", "sent")])
        threads.mark_sent(conn, move_id, now=self.now + 99)  # only a planned move can be sent
        self.assertEqual(threads.get(conn, thread_id)["last_nudged_at"], self.now)

    def test_sweep_expires_moves_and_rests_stale_threads(self):
        conn = self.conn()
        lapsed = self.thread("Lapsed move")
        self.move(lapsed, expires=self.now - 1)
        old = self.now - (threads.DORMANT_AFTER_DAYS + 1) * DAY
        stale = self.thread("Stale", touched_at=old)
        self.move(stale)
        ahead = self.thread("Event ahead", touched_at=old, horizon="2099-01-01")
        threads.sweep(conn, self.now)
        conn.commit()
        status = dict(conn.execute("SELECT situation, status FROM threads").fetchall())
        self.assertEqual(status, {"Lapsed move": "active", "Stale": "dormant", "Event ahead": "active"})
        self.assertEqual(self.moves_of(lapsed), [("ask", "expired")])
        self.assertEqual(self.moves_of(stale), [("ask", "superseded")])
        self.assertIsNotNone(ahead)

    def test_sweep_caps_active_threads_by_recency(self):
        conn = self.conn()
        with patch.object(threads, "MAX_ACTIVE_THREADS", 2):
            for age in (3, 1, 2):
                self.thread(f"age {age}", touched_at=self.now - age * 60)
            threads.sweep(conn, self.now)
            conn.commit()
        active = [r[0] for r in conn.execute(
            "SELECT situation FROM threads WHERE status='active' ORDER BY touched_at DESC")]
        self.assertEqual(active, ["age 1", "age 2"])

    def test_user_actions_and_feedback_summary(self):
        a, b, c = self.thread("Alpha"), self.thread("Beta"), self.thread("Gamma")
        self.move(a)
        self.assertEqual(threads.close(a)["status"], "ok")
        self.assertEqual(threads.close(a)["status"], "not_found")  # already closed
        self.assertEqual(threads.close(b, declined=True)["status"], "ok")
        self.assertEqual(threads.snooze(c, days=2)["days"], 2)
        self.assertEqual(threads.vote(c, "meh")["status"], "ok")
        self.assertEqual(threads.vote(c, "love")["status"], "bad_vote")
        self.assertEqual(threads.vote("1", "liked")["status"], "bad_thread_id")
        conn = self.conn()
        reasons = dict(conn.execute("SELECT situation, closed_reason FROM threads WHERE status='closed'"))
        self.assertEqual(reasons, {"Alpha": "user marked done", "Beta": "user asked to stop"})
        self.assertEqual(self.moves_of(a), [("ask", "superseded")])
        self.assertGreater(threads.get(conn, c)["snooze_until"], self.now + DAY)
        self.assertEqual(threads.feedback_summary(conn),
                         "meh(Gamma); snooze(Gamma); stop(Beta); done(Alpha)")

    def test_a_plan_never_unticks_a_step_but_the_user_can(self):
        tid = self.thread("Moving to Denver.")
        step = lambda text, done=False: {"text": text, "done": done}  # noqa: E731
        plan = lambda *steps: threads.ThreadUpdate(tid, {"steps": list(steps)})  # noqa: E731
        conn = self.conn()
        threads.apply(conn, [plan(step("Book movers"), step("Find an apartment"))], now=self.now)
        conn.commit()
        self.assertEqual(threads.set_step(tid, "Book movers", True)["status"], "ok")
        self.assertEqual(threads.set_step(tid, "Sell the couch", True)["status"], "not_found")
        # The next plan forgets the tick and rewords a step: the tick holds.
        threads.apply(conn, [plan(step("Book movers"), step("Find a flat"), step("Pack", True))],
                      now=self.now)
        conn.commit()
        self.assertEqual(threads.get(conn, tid)["steps"],
                         [step("Book movers", True), step("Find a flat"), step("Pack", True)])
        self.assertEqual(threads.set_step(tid, "Pack", False)["status"], "ok")
        self.assertEqual(threads.get(conn, tid)["steps"][2], step("Pack"))
        self.assertEqual(threads.feedback_summary(conn), "none yet")  # ticks are not votes
        self.assertEqual(threads.index(conn)[0]["steps"][0], step("Book movers", True))
        threads.close(tid)
        self.assertEqual(threads.set_step(tid, "Find a flat", True)["status"], "not_found")

    def test_index_lists_open_threads_active_first_with_planned_moves(self):
        dormant = self.thread("Resting", status="dormant", touched_at=self.now)
        active = self.thread("Going", touched_at=self.now - DAY)
        self.thread("Finished", status="closed")
        self.move(active, "offer")
        index = threads.index(self.conn())
        self.assertEqual([t["id"] for t in index], [active, dormant])
        self.assertEqual(index[0]["planned"], [{"kind": "offer", "brief": "offer brief"}])


class TestDeletedSessions(ThreadsTestCase):
    def evidence(self, thread_id, session_id):
        conn = self.conn()
        conn.execute("INSERT INTO thread_sessions(thread_id, session_id, evidence) VALUES(?, ?, 'q')",
                     (thread_id, session_id))
        conn.commit()

    def test_a_deleted_chat_takes_its_only_threads_along(self):
        only = self.thread("Only from the deleted chat")
        shared = self.thread("Also discussed elsewhere")
        for thread_id, session in ((only, "gone"), (shared, "gone"), (shared, "kept")):
            self.evidence(thread_id, session)
        self.move(only)
        conn = self.conn()
        conn.execute("INSERT INTO dirty(session_id, ended_at) VALUES('gone', 1)")
        conn.execute("INSERT INTO scans(session_id, scanned_at, items_found, tokens, msg_count)"
                     " VALUES('gone', 1, 0, 0, 3)")
        conn.commit()
        runtime.on_session_delete(session_id="gone", reason="delete")
        conn = self.conn()
        self.assertIsNone(threads.get(conn, only))
        self.assertEqual(self.moves_of(only), [])
        self.assertIsNotNone(threads.get(conn, shared))
        self.assertEqual(conn.execute("SELECT session_id FROM thread_sessions").fetchall(), [("kept",)])
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM dirty").fetchone()[0], 0)
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM scans").fetchone()[0], 0)

    def test_archives_prunes_and_compaction_forget_nothing(self):
        thread_id = self.thread()
        self.evidence(thread_id, "s1")
        for reason in ("archive", "prune", "compression"):
            runtime.on_session_delete(session_id="s1", reason=reason, deleted_ids=["s1"])
        self.assertIsNotNone(threads.get(self.conn(), thread_id))


class TestReplan(ThreadsTestCase):
    def test_nothing_due_makes_no_call(self):
        self.thread(review_at=self.now + DAY)
        with FakeLLM() as llm:
            self.assertIsNone(planner.replan_due())
        self.assertEqual(llm.prompts, [])

    def test_replans_due_threads_and_postpones_the_ones_left_out(self):
        first = self.thread("Trip in spring", review_at=self.now - 60)
        second = self.thread("Learning piano", review_at=self.now - 30)
        self.move(first, "ask", state="sent")
        payload = {"threads": [{"id": first, "situation": "Trip in spring, flights booked.",
                                "moves": [{"kind": "check_in", "brief": "Ask about hotels"}]}]}
        with FakeLLM(reply(payload)) as llm:
            result = planner.replan_due()
        self.assertEqual(result, {"status": "ok", "due": 2, "threads": [first]})
        self.assertIn("Learning piano", llm.prompts[0])
        self.assertIn('"sent"', llm.prompts[0])  # move history reaches the planner
        conn = self.conn()
        self.assertEqual(threads.get(conn, first)["situation"], "Trip in spring, flights booked.")
        self.assertEqual(self.moves_of(first), [("ask", "sent"), ("check_in", "planned")])
        self.assertAlmostEqual(threads.get(conn, second)["review_at"],
                               self.now + planner.REPLAN_SKIPPED_SECONDS, delta=5)

    def test_failed_call_or_reply_backs_off(self):
        thread_id = self.thread(review_at=self.now - 60)
        for answer, status in ((RuntimeError("model down"), "llm_error"), ("not json", "parse_error")):
            with self.subTest(status=status):
                conn = self.conn()
                conn.execute("UPDATE threads SET review_at=? WHERE id=?", (self.now - 60, thread_id))
                conn.commit()
                with FakeLLM(answer):
                    self.assertEqual(planner.replan_due()["status"], status)
                self.assertAlmostEqual(threads.get(self.conn(), thread_id)["review_at"],
                                       self.now + planner.REPLAN_RETRY_SECONDS, delta=5)


class TestMigrationToThreads(ThreadsTestCase):
    def test_v4_tool_moves_are_superseded_and_their_threads_replanned(self):
        db_path = Path(self.tmp) / "pulse-lite" / "pulse-lite.db"
        db_path.parent.mkdir(parents=True)
        raw = sqlite3.connect(str(db_path))
        raw.executescript(f"""
            CREATE TABLE threads(id INTEGER PRIMARY KEY AUTOINCREMENT, situation TEXT NOT NULL,
              known TEXT NOT NULL DEFAULT '[]', unknown TEXT NOT NULL DEFAULT '[]',
              horizon TEXT NOT NULL DEFAULT 'none', review_at REAL NOT NULL DEFAULT 0,
              status TEXT NOT NULL DEFAULT 'active', closed_reason TEXT NOT NULL DEFAULT '',
              snooze_until REAL NOT NULL DEFAULT 0, created_at REAL NOT NULL,
              updated_at REAL NOT NULL, touched_at REAL NOT NULL, last_nudged_at REAL);
            CREATE TABLE moves(id INTEGER PRIMARY KEY AUTOINCREMENT, thread_id INTEGER NOT NULL,
              kind TEXT NOT NULL, brief TEXT NOT NULL, why TEXT NOT NULL DEFAULT '',
              not_before REAL NOT NULL, expires REAL NOT NULL,
              needs_tools INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT 'planned',
              created_at REAL NOT NULL, sent_at REAL, outcome TEXT NOT NULL DEFAULT '',
              event_id INTEGER);
            INSERT INTO threads(situation, review_at, created_at, updated_at, touched_at) VALUES
              ('Weather before the trip', {self.now + 9 * DAY}, 1, 1, 1),
              ('Planning a party', {self.now + 9 * DAY}, 1, 1, 1);
            INSERT INTO moves(thread_id, kind, brief, not_before, expires, needs_tools, created_at)
              VALUES (1, 'inform', 'Share the forecast', 0, {self.now + DAY}, 1, 1),
                     (2, 'ask', 'Ask the date', 0, {self.now + DAY}, 0, 1);
            PRAGMA user_version = 4;
        """)
        raw.close()
        conn = self.conn()
        self.assertEqual(self.moves_of(1), [("inform", "superseded")])
        self.assertEqual(self.moves_of(2), [("ask", "planned")])
        # v5 re-plans the thread that lost its tool move; v7 then re-plans
        # every active thread so each gains a title and steps.
        self.assertEqual([t["id"] for t in threads.due_for_review(conn, self.now, 10)], [1, 2])
        self.assertNotIn("needs_tools", {r[1] for r in conn.execute("PRAGMA table_info(moves)")})

    def test_v6_threads_gain_title_and_steps_and_active_ones_are_replanned(self):
        active = self.thread("Going", review_at=self.now + 9 * DAY)
        dormant = self.thread("Resting", status="dormant", review_at=self.now + 9 * DAY)
        conn = self.conn()
        conn.execute("ALTER TABLE threads DROP COLUMN title")
        conn.execute("ALTER TABLE threads DROP COLUMN steps")
        conn.execute("PRAGMA user_version = 6")
        conn.commit()
        conn = self.conn()
        self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], store.SCHEMA_VERSION)
        self.assertEqual((threads.get(conn, active)["title"], threads.get(conn, active)["steps"]), ("", []))
        self.assertEqual([t["id"] for t in threads.due_for_review(conn, self.now, 10)], [active])
        self.assertGreater(threads.get(conn, dormant)["review_at"], self.now)

    def test_v3_items_become_threads_and_promises_are_dropped(self):
        db_path = Path(self.tmp) / "pulse-lite" / "pulse-lite.db"
        db_path.parent.mkdir(parents=True)
        raw = sqlite3.connect(str(db_path))
        raw.executescript("""
            CREATE TABLE items(id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL,
              text TEXT NOT NULL, evidence TEXT NOT NULL, due TEXT,
              explicit INTEGER NOT NULL DEFAULT 0, session_id TEXT NOT NULL,
              created_at REAL NOT NULL, status TEXT NOT NULL DEFAULT 'open',
              topic TEXT NOT NULL DEFAULT '', snooze_until REAL NOT NULL DEFAULT 0,
              score REAL NOT NULL DEFAULT 0, last_nudged_at REAL);
            CREATE TABLE signals_seen(signal_key TEXT PRIMARY KEY, seen_at REAL NOT NULL);
            INSERT INTO items(kind, text, evidence, due, session_id, created_at, status) VALUES
              ('commitment', 'Renew the passport', 'I will renew it', '2026-12-11T09:00', 's1', 5, 'open'),
              ('curiosity', 'Curious about sourdough', 'how does sourdough work', NULL, 's2', 6, 'delivered'),
              ('promise', 'Hermes will summarize the thread', 'I will pull it', NULL, 's3', 7, 'open'),
              ('watch', 'Done already', 'tell me when', NULL, 's4', 8, 'done');
            PRAGMA user_version = 3;
        """)
        raw.close()
        conn = self.conn()
        rows = conn.execute("SELECT situation, known, horizon, review_at, status FROM threads"
                            " ORDER BY id").fetchall()
        self.assertEqual(rows, [
            ("Renew the passport", '["I will renew it"]', "2026-12-11", 0, "active"),
            ("Curious about sourdough", '["how does sourdough work"]', "none", 0, "active"),
        ])
        self.assertEqual(conn.execute("SELECT session_id FROM thread_sessions ORDER BY thread_id")
                         .fetchall(), [("s1",), ("s2",)])
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertNotIn("signals_seen", tables)
        self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], store.SCHEMA_VERSION)


class TestGateOverMoves(ThreadsTestCase):
    def test_no_due_move_returns_empty_without_a_call(self):
        self.move(self.thread("Later"), not_before=self.now + DAY)
        with FakeLLM() as llm:
            result = gate.choose_and_compose(self.conn(), Path(self.tmp), clock.now(),
                                             serendipity_enabled=False)
        self.assertEqual((result["status"], result["detail"]), ("empty", "no due moves"))
        self.assertEqual(llm.prompts, [])

    def test_signals_are_context_and_the_chosen_move_is_returned(self):
        thread_id = self.thread("Training for a half marathon.")
        move_id = self.move(thread_id, "check_in")
        decision = {"send": True, "score": 8, "chosen_index": 0, "why_now": "natural_moment", "reason": "race is close",
                    "message": "How did the long run go this weekend?"}
        memories = [{"signal_key": "mnemosyne:1", "date": "2026-11-01", "text": "Prefers mornings"}]
        with FakeLLM(reply(decision)) as llm, \
                patch.object(signals, "gather_memories", return_value=memories), \
                patch.object(signals, "gather_vault_signals", return_value=[]), \
                patch.object(signals, "gather_local_signals", return_value=[]):
            result = gate.choose_and_compose(self.conn(), Path(self.tmp), clock.now())
        self.assertEqual((result["status"], result["move_id"], result["thread_id"]),
                         ("ok", move_id, thread_id))
        context = json.loads(llm.prompts[0].split("Context JSON:\n", 1)[1])
        self.assertEqual(context["supporting_signals"],
                         [{"source": "memory", "date": "2026-11-01", "text": "Prefers mornings"}])
        self.assertEqual(context["candidates"][0]["situation"], "Training for a half marathon.")
        self.assertNotIn("move_id", context["candidates"][0])

    def test_jev_strong_move_without_a_confident_signal_is_written_from_the_move(self):
        context = {"local_time": "2026-12-10 10:00 (Thursday)", "feedback_history": "none yet",
                   "candidates": [{"index": 0, "kind": "ask", "brief": "Ask about the car seat"}],
                   "supporting_signals": [{"source": "vault", "title": "Unrelated note"}]}
        answers = {"quality_0": {"p": {"3": 0.9, "0": 0.1}},  # level index 3 = score 8
                   "support_0": {"choice": "signal_0", "confidence": 0.4}}
        prompts = []
        decision = gate.decide_jev(context, 5, lambda *_: {"action": "rank", "answers": answers},
                                   lambda prompt: prompts.append(prompt) or "Got a car seat yet?")
        self.assertEqual((decision["send"], decision["score"]), (True, 8))
        self.assertNotIn("Unrelated note", prompts[0])  # an unconfident signal stays out

    def test_automation_memories_never_reach_the_gate(self):
        for session_id, content, expected in (
            ("hermes_cron_daily-questions-001_20260920_070005", "A long enough memory body here.", True),
            ("agent:daily:cron:job", "A long enough memory body here.", True),
            ("hermes_agent:daily:local:dm:1", "[USER] [Cronjob \"x\" output] long enough text", True),
            ("hermes_agent:daily:local:dm:1", "Pulse-lite nudge about the trip list", True),
            ("hermes_agent:daily:local:dm:1", "Prefers vegetarian restaurants nearby.", False),
            ("hermes_20261109_193843_b31d41", "Has a microphone for the home studio.", False),
        ):
            with self.subTest(session_id=session_id, content=content):
                self.assertIs(signals._from_automation(session_id, content), expected)


class TestClockParsing(unittest.TestCase):
    def test_parse_local_dates_and_minutes(self):
        start = datetime(2026, 12, 11, tzinfo=CHICAGO).timestamp()
        self.assertEqual(clock.parse_local("2026-12-11"), start)
        self.assertEqual(clock.parse_local("2026-12-11", end_of_day=True), start + DAY)
        self.assertEqual(clock.parse_local("2026-12-11T09:30"), start + 9.5 * 3600)
        self.assertEqual(clock.parse_local("2026-12-11 09:30"), start + 9.5 * 3600)
        for bad in (None, "", "tomorrow", "2026-02-30", "2026-12-11T25:00", 20261211):
            with self.subTest(bad=bad):
                self.assertIsNone(clock.parse_local(bad))


if __name__ == "__main__":
    unittest.main()

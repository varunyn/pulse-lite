"""Responses and timing (no LLM).

* responses: a move delivered into the home chat is judged `engaged` or
  `ignored` by whether the user replied there in time; the outcomes reach the
  re-plan and, as a response profile, the planner and the gate.
* timing: the gate must say why a send cannot wait (`why_now`).
"""
from __future__ import annotations

import os
import sqlite3
import sys
import time
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_pulse_lite import (  # noqa: E402
    NOW_DT, FakeAux, PulseLiteTestCase, _core, clock, engine, gate, ledger, run_tick, store,
)

hermes_state = _core("hermes_state")
host = _core("host")
planner = _core("planner")
threads = _core("threads")

HOME = "agent:daily:local:dm:home"
HOUR = 3600.0
WINDOW = threads.RESPONSE_WINDOW_HOURS * HOUR


class StateDb:
    """A Hermes state.db with the metadata columns current Hermes writes."""

    def make_state_db(self, *, timestamps=True):
        conn = sqlite3.connect(str(Path(os.environ["HERMES_HOME"]) / "state.db"))
        try:
            conn.execute("CREATE TABLE sessions(id TEXT PRIMARY KEY, session_key TEXT, source TEXT)")
            conn.execute(
                "CREATE TABLE messages(id INTEGER PRIMARY KEY AUTOINCREMENT,"
                " session_id TEXT NOT NULL, role TEXT NOT NULL, content TEXT,"
                + (" timestamp REAL NOT NULL," if timestamps else "")
                + " platform_message_id TEXT, display_kind TEXT, message_uid TEXT)")
            conn.executemany("INSERT INTO sessions VALUES(?, ?, 'local')",
                             [("s-home", HOME), ("s-home-2", HOME), ("s-other", "agent:daily:other")])
            conn.commit()
        finally:
            conn.close()

    def say(self, ts, content="hi", *, role="user", session_id="s-home",
            display_kind=None, pmid=None):
        conn = sqlite3.connect(str(Path(os.environ["HERMES_HOME"]) / "state.db"))
        try:
            conn.execute(
                "INSERT INTO messages(session_id, role, content, timestamp,"
                " platform_message_id, display_kind) VALUES(?,?,?,?,?,?)",
                (session_id, role, content, ts, pmid, display_kind))
            conn.commit()
        finally:
            conn.close()


class ResponsesCase(StateDb, PulseLiteTestCase):
    def sent_move(self, sent_at, *, kind="ask", session_key=HOME, why_now=""):
        """A move sent at *sent_at* (into the home chat unless session_key='')."""
        thread_id, move_id = self.insert_move(kind=kind)
        with store.transaction() as conn:
            threads.mark_sent(conn, move_id, now=sent_at, session_key=session_key)
            if why_now:
                conn.execute("INSERT INTO tick_events(ts, status, channel, move_id, why_now)"
                             " VALUES(?, 'delivered', 'home', ?, ?)", (sent_at, move_id, why_now))
        return move_id

    def outcome(self, move_id):
        with store.opened() as conn:
            return conn.execute("SELECT outcome, replied_at FROM moves WHERE id=?",
                                (move_id,)).fetchone()

    def resolve(self, now=None):
        with store.transaction() as conn:
            return threads.resolve_outcomes(conn, time.time() if now is None else now)


# ── reading replies ──────────────────────────────────────────────────────────

class TestFirstReply(ResponsesCase):
    def test_only_genuine_user_turns_in_the_home_chat_count(self):
        self.make_state_db()
        self.say(101, "nudge", display_kind="internal_notification",
                 pmid='["plugin","pulse-lite","%s"]' % HOME)
        self.say(102, "done", display_kind="process_complete")
        self.say(103, "relay", pmid='["async_delegation","x",""]')
        self.say(104, "answer", role="assistant")
        self.say(105, "other chat", session_id="s-other")
        self.assertEqual(hermes_state.first_reply(HOME, after=100, until=200), (None, True))
        self.say(106, "steered", display_kind="steer")
        self.assertEqual(hermes_state.first_reply(HOME, after=100, until=200), (106.0, True))
        # A later session of the same chat counts too; plain gateway ids are typed text.
        self.say(107, "typed", session_id="s-home-2", pmid="a917c995a5434aee")
        self.assertEqual(hermes_state.first_reply(HOME, after=106, until=200), (107.0, True))

    def test_window_bounds(self):
        self.make_state_db()
        self.say(100, "before")
        self.say(300, "after")
        self.assertEqual(hermes_state.first_reply(HOME, after=100, until=299), (None, True))
        self.assertEqual(hermes_state.first_reply(HOME, after=100, until=300), (300.0, True))

    def test_unanswerable_stores(self):
        self.assertEqual(hermes_state.first_reply(HOME, after=0, until=1e12), (None, False))
        self.make_state_db(timestamps=False)
        self.assertEqual(hermes_state.first_reply(HOME, after=0, until=1e12), (None, False))
        self.assertEqual(hermes_state.first_reply("", after=0, until=1e12), (None, False))


# ── outcomes ─────────────────────────────────────────────────────────────────

class TestOutcomes(ResponsesCase):
    def test_replies_closed_windows_and_open_windows(self):
        self.make_state_db()
        now = time.time()
        replied = self.sent_move(now - 2 * WINDOW)
        self.say(now - 2 * WINDOW + HOUR, "oh yes, about that")
        ignored = self.sent_move(now - 4 * WINDOW)
        self.say(now - 3 * WINDOW + HOUR, "late, outside the window")
        waiting = self.sent_move(now - HOUR)
        pushed = self.sent_move(now - 4 * WINDOW, session_key="")
        self.assertEqual(self.resolve(now), 2)
        self.assertEqual(self.outcome(replied), ("engaged", now - 2 * WINDOW + HOUR))
        self.assertEqual(self.outcome(ignored), ("ignored", None))
        self.assertEqual(self.outcome(waiting), ("", None))
        self.assertEqual(self.outcome(pushed), ("", None))

        # A reply inside a still-open window decides it right away; judged
        # moves are never judged again.
        self.say(now - HOUR / 2, "thanks!")
        self.assertEqual(self.resolve(now), 1)
        self.assertEqual(self.outcome(waiting)[0], "engaged")
        self.assertEqual(self.resolve(now + 10 * WINDOW), 0)

    def test_unreadable_store_never_judges_blind(self):
        move = self.sent_move(time.time() - 3 * WINDOW)
        self.assertEqual(self.resolve(), 0)
        self.assertEqual(self.outcome(move), ("", None))

    def test_profile_and_summary(self):
        now = time.time()
        with store.opened() as conn:
            self.assertEqual(threads.response_profile(conn), "none yet")
        for kind, outcome, why in (("ask", "engaged", "natural_moment"),
                                   ("ask", "ignored", "natural_moment"),
                                   ("check_in", "ignored", "deadline"),
                                   ("remind", "", "deadline")):
            move = self.sent_move(now - HOUR, kind=kind, why_now=why)
            with store.transaction() as conn:
                conn.execute("UPDATE moves SET outcome=? WHERE id=?", (outcome, move))
        self.sent_move(now - HOUR, kind="offer", session_key="")  # pushed: not counted
        with store.opened() as conn:
            profile = threads.response_profile(conn)
            summary = threads.outcome_summary(conn, now - 2 * HOUR)
        self.assertEqual(profile, "ask: replied 1 of 2; check_in: replied 0 of 1")
        self.assertEqual((summary["engaged"], summary["ignored"], summary["pending"]), (1, 2, 1))
        self.assertEqual(summary["rate"], 0.333)
        self.assertEqual(summary["by_kind"]["ask"], {"engaged": 1, "ignored": 1, "pending": 0})
        self.assertEqual(summary["by_why_now"]["deadline"], {"engaged": 0, "ignored": 1, "pending": 1})


class TestOutcomesInThePipeline(ResponsesCase):
    def test_home_delivery_is_judgeable_and_records_why_now(self):
        host.set_home(HOME)
        _, move = self.insert_move(kind="check_in")
        fake = FakeAux({"send": True, "score": 8, "chosen_index": 0, "why_now": "natural_moment",
                        "reason": "it happened", "message": "How did it go?"})
        fake.install()
        with patch.object(clock, "now", return_value=NOW_DT):
            result = run_tick(inject=Mock(return_value=True), spontaneous_jitter=False)
        self.assertEqual((result["status"], result["why_now"]), ("delivered", "natural_moment"))
        self.assertEqual(fake.candidates()["response_profile"], "none yet")
        with store.opened() as conn:
            self.assertEqual(conn.execute("SELECT session_key, outcome FROM moves WHERE id=?",
                                          (move,)).fetchone(), (HOME, ""))
            self.assertEqual(conn.execute("SELECT why_now FROM tick_events WHERE move_id=?",
                                          (move,)).fetchone(), ("natural_moment",))

    def test_push_delivery_is_never_judged(self):
        host.set_home(HOME)
        _, move = self.insert_move()
        FakeAux({"send": True, "score": 8, "chosen_index": 0, "why_now": "natural_moment",
                 "reason": "r", "message": "Any news?"}).install()
        with patch.object(clock, "now", return_value=NOW_DT):
            result = run_tick(inject=Mock(return_value=False), push_send=Mock(return_value=True),
                              spontaneous_jitter=False)
        self.assertEqual(result["status"], "pushed")
        with store.opened() as conn:
            self.assertEqual(conn.execute("SELECT state, session_key FROM moves WHERE id=?",
                                          (move,)).fetchone(), ("sent", ""))

    def test_tick_judges_before_replanning_and_funnel_reports(self):
        self.make_state_db()
        sent_at = time.time() - 2 * HOUR
        move = self.sent_move(sent_at, why_now="natural_moment")
        self.say(sent_at + 60, "good call, booked it")
        seen_by_replan = []
        with patch.object(clock, "now", return_value=NOW_DT), \
                patch.object(planner, "replan_due",
                             side_effect=lambda **_: seen_by_replan.append(self.outcome(move)[0])):
            run_tick(inject=None)
        self.assertEqual(seen_by_replan, ["engaged"])
        responses = ledger.funnel(hours=24)["responses"]
        self.assertEqual((responses["engaged"], responses["rate"]), (1, 1.0))

    def test_status_reports_the_week(self):
        runtime = _core("runtime")
        commands = _core("commands")
        move = self.sent_move(time.time() - HOUR)
        with store.transaction() as conn:
            conn.execute("UPDATE moves SET outcome='engaged' WHERE id=?", (move,))
        self.assertEqual(runtime.status()["responses_7d"]["engaged"], 1)
        self.assertIn("You replied to 1 of 1 this week.", commands.slash("status"))

    def test_planner_prompts_carry_the_profile_and_outcomes(self):
        self.assertIn("Response profile: ask: replied 1 of 2",
                      planner.scan_prompt([], "", [], "ask: replied 1 of 2"))
        replan = planner.replan_prompt([], "2026-12-07 10:00 Monday", "ask: replied 0 of 1")
        self.assertIn("Response profile: ask: replied 0 of 1", replan)
        self.assertIn('"ignored" when they did not', replan)
        self.assertIn('{"threads": [...]}', replan)

        move = self.sent_move(time.time() - 3 * WINDOW)
        with store.transaction() as conn:
            conn.execute("UPDATE moves SET outcome='ignored' WHERE id=?", (move,))
            conn.execute("UPDATE threads SET review_at=0")
            [due] = threads.due_for_review(conn, time.time(), 8)
        self.assertEqual(due["sent"][0]["outcome"], "ignored")


# ── timing ───────────────────────────────────────────────────────────────────

class TestWhyNow(ResponsesCase):
    def decide(self, why_now, *, kind="ask", horizon=None):
        thread_id, _ = self.insert_move(kind=kind)
        if horizon:
            with store.transaction() as conn:
                conn.execute("UPDATE threads SET horizon=? WHERE id=?", (horizon, thread_id))
        return self.gate({"send": True, "score": 8, "chosen_index": 0, "why_now": why_now,
                          "reason": "r", "message": "A short message."}, now_dt=NOW_DT)[0]

    def test_could_wait_holds_back_whatever_the_score(self):
        result = self.decide("none")
        self.assertEqual((result["status"], result["why_now"]), ("gated_silent", "none"))
        self.assertIn("could wait", result["detail"])

    def test_deadline_needs_a_reminder_or_a_dated_horizon(self):
        result = self.decide("deadline")
        self.assertEqual(result["status"], "gated_silent")
        self.assertIn("deadline", result["detail"])

    def test_deadline_with_a_reminder(self):
        self.assertEqual(self.decide("deadline", kind="remind")["status"], "ok")

    def test_deadline_with_a_dated_horizon(self):
        self.assertEqual(self.decide("deadline", horizon="2026-12-10..2026-12-12")["status"], "ok")

    def test_ongoing_horizon_is_not_a_deadline(self):
        self.assertEqual(self.decide("deadline", horizon="ongoing")["status"], "gated_silent")

    def test_other_reasons_send(self):
        for why_now in ("fresh_signal", "natural_moment"):
            with self.subTest(why_now=why_now):
                result = self.decide(why_now)
                self.assertEqual((result["status"], result["why_now"]), ("ok", why_now))

    def test_digest_and_prompt(self):
        self.insert_move()
        FakeAux({"send": True, "score": 8, "chosen_index": 0, "why_now": "fresh_signal",
                 "reason": "r", "message": "Saw your note."}).install()
        digest = engine.compose(engine.Settings(serendipity_enabled=False), now_dt=NOW_DT)
        self.assertEqual(digest["why_now"], "fresh_signal")
        prompt = gate.gate_prompt(7)
        self.assertIn('"why_now"', prompt)
        self.assertIn("Usefulness alone is not a reason to interrupt", prompt)

    def test_jev_derives_why_now(self):
        context = {
            "local_time": "x", "feedback_history": "none yet", "response_profile": "none yet",
            "candidates": [{"index": 0, "kind": "ask", "brief": "b", "situation": "s"},
                           {"index": 1, "kind": "remind", "brief": "b", "situation": "s"}],
            "supporting_signals": [{"source": "vault", "text": "a clipping"}],
        }

        def ranked(index, support=0.0):
            answers = {f"quality_{i}": {"p": {"3": 1.0 if i == index else 0.0}} for i in range(2)}
            answers.update({f"support_{i}": {"choice": "signal_0", "confidence": support}
                            for i in range(2)})
            return lambda *_: {"action": "rank", "answers": answers}

        write = lambda _prompt: "A short note."  # noqa: E731
        self.assertEqual(gate.decide_jev(context, 7, ranked(1), write)["why_now"], "deadline")
        self.assertEqual(gate.decide_jev(context, 7, ranked(0), write)["why_now"], "natural_moment")
        self.assertEqual(gate.decide_jev(context, 7, ranked(0, 0.9), write)["why_now"], "fresh_signal")


class TestSchemaV6(PulseLiteTestCase):
    def test_v5_database_gains_reply_and_timing_columns(self):
        with store.opened():
            pass
        db = Path(self.tmp) / "pulse-lite" / "pulse-lite.db"
        raw = sqlite3.connect(str(db))
        try:
            raw.execute("DROP INDEX idx_moves_awaiting_reply")
            for table, column in (("moves", "session_key"), ("moves", "replied_at"),
                                  ("tick_events", "why_now")):
                raw.execute(f"ALTER TABLE {table} DROP COLUMN {column}")
            raw.execute("INSERT INTO home(session_key, set_at) VALUES(?, 0)", (HOME,))
            raw.execute("INSERT INTO moves(id, thread_id, kind, brief, not_before, expires, state,"
                        " created_at, sent_at) VALUES(1, 1, 'ask', 'b', 0, 1, 'sent', 0, 5),"
                        " (2, 1, 'ask', 'b', 0, 1, 'sent', 0, 5)")
            raw.execute("INSERT INTO tick_events(ts, status, channel, move_id) VALUES"
                        " (5, 'delivered', 'home', 1), (5, 'pushed', 'push', 2)")
            raw.execute("PRAGMA user_version = 5")
            raw.commit()
        finally:
            raw.close()
        with store.opened() as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], store.SCHEMA_VERSION)
            moves = {r[1] for r in conn.execute("PRAGMA table_info(moves)")}
            events = {r[1] for r in conn.execute("PRAGMA table_info(tick_events)")}
            keys = dict(conn.execute("SELECT id, session_key FROM moves"))
        self.assertLessEqual({"session_key", "replied_at"}, moves)
        self.assertIn("why_now", events)
        self.assertEqual(keys, {1: HOME, 2: ""})  # only the home delivery is judgeable

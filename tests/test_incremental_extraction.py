"""Regression tests for incremental extraction reconciliation and scoped dedup."""
from __future__ import annotations

import importlib
import importlib.util
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import types
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PKG_NAME = "pulse_lite_under_test"


def _load_package():
    if PKG_NAME in sys.modules:
        return sys.modules[PKG_NAME]
    spec = importlib.util.spec_from_file_location(
        PKG_NAME, ROOT / "__init__.py", submodule_search_locations=[str(ROOT)]
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[PKG_NAME] = mod
    spec.loader.exec_module(mod)
    return mod


_load_package()
extraction = importlib.import_module(f"{PKG_NAME}.core.extraction")
items = importlib.import_module(f"{PKG_NAME}.core.items")
paths = importlib.import_module(f"{PKG_NAME}.core.paths")
store = importlib.import_module(f"{PKG_NAME}.core.store")
transcripts = importlib.import_module(f"{PKG_NAME}.core.transcripts")


def mark_delivered(item_ids):
    with store.transaction() as conn:
        items.mark_nudged(conn, item_ids, home=True)


class IncrementalExtractionTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="pulse_lite_inc_")
        self._prev_home = os.environ.get("HERMES_HOME")
        self._prev_home_fn = paths.home
        self._prev_export = transcripts.export_messages
        self._prev_aux = sys.modules.get("agent.auxiliary_client")
        self._prev_agent = sys.modules.get("agent")
        os.environ["HERMES_HOME"] = self.tmp
        paths.home = lambda: Path(self.tmp)

    def _queued(self):
        conn = store.connect()
        try:
            return conn.execute("SELECT session_id, attempts FROM dirty ORDER BY session_id").fetchall()
        finally:
            conn.close()

    def tearDown(self):
        paths.home = self._prev_home_fn
        transcripts.export_messages = self._prev_export
        if self._prev_home is None:
            os.environ.pop("HERMES_HOME", None)
        else:
            os.environ["HERMES_HOME"] = self._prev_home
        if self._prev_aux is None:
            sys.modules.pop("agent.auxiliary_client", None)
        else:
            sys.modules["agent.auxiliary_client"] = self._prev_aux
        if self._prev_agent is None:
            sys.modules.pop("agent", None)
        else:
            sys.modules["agent"] = self._prev_agent
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _install_llm(self, responder):
        calls = []
        aux = types.ModuleType("agent.auxiliary_client")

        def call_llm(**kw):
            prompt = kw["messages"][0]["content"]
            calls.append(prompt)
            reply = responder(prompt, len(calls))
            if isinstance(reply, Exception):
                raise reply
            content = reply if isinstance(reply, str) else json.dumps(reply)
            return {"choices": [{"message": {"content": content}}]}

        aux.call_llm = call_llm
        sys.modules["agent"] = types.ModuleType("agent")
        sys.modules["agent.auxiliary_client"] = aux
        return calls

    def _items(self):
        conn = store.connect()
        try:
            rows = conn.execute(
                "SELECT id, session_id, kind, topic, text, evidence, due, status"
                " FROM items ORDER BY id"
            ).fetchall()
        finally:
            conn.close()
        return [
            {
                "id": r[0], "session_id": r[1], "kind": r[2], "topic": r[3],
                "text": r[4], "evidence": r[5], "due": r[6], "status": r[7],
            }
            for r in rows
        ]

    def test_reconciles_open_and_delivered_items_in_one_call_while_inserting_new(self):
        turn1 = [
            {"role": "user", "content": "INITIAL_TOKEN I will renew my passport on Friday."},
            {"role": "assistant", "content": "I'll check the renewal portal status tomorrow."},
            {"role": "user", "content": "Also remind me to call the dentist."},
            {"role": "assistant", "content": "Noted."},
        ]
        transcripts.export_messages = lambda _sid: (list(turn1), True)
        calls1 = self._install_llm(lambda _p, _n: {
            "items": [
                {"kind": "commitment", "topic": "passport",
                 "text": "The user will renew their passport on Friday.",
                 "evidence": "I will renew my passport on Friday.",
                 "due": "2026-12-11", "explicit": True},
                {"kind": "promise", "topic": "renewal portal",
                 "text": "Hermes will check the renewal portal status tomorrow.",
                 "evidence": "I'll check the renewal portal status tomorrow.",
                 "due": "2026-12-08", "explicit": True},
                {"kind": "commitment", "topic": "dentist",
                 "text": "The user will call the dentist.",
                 "evidence": "Also remind me to call the dentist.",
                 "due": None, "explicit": True},
            ]
        })
        res1 = extraction.scan_session("s1")
        self.assertEqual(res1["status"], "ok")
        self.assertEqual(len(calls1), 1)
        # First scan with no tracked items incurs no reconciliation addendum.
        self.assertNotIn("Existing open items tracked earlier", calls1[0])

        rows = self._items()
        passport_id, portal_id, dentist_id = rows[0]["id"], rows[1]["id"], rows[2]["id"]
        mark_delivered([passport_id])

        turn2 = turn1 + [
            {"role": "user", "content": "FOLLOWUP_TOKEN I renewed my passport! Cancel the portal check too, I already saw it. Remind me to buy stamps."},
            {"role": "assistant", "content": "Great, noted for stamps."},
        ]
        transcripts.export_messages = lambda _sid: (list(turn2), True)
        calls2 = self._install_llm(lambda _p, _n: {
            "items": [
                {"kind": "commitment", "topic": "stamps",
                 "text": "The user will buy stamps.",
                 "evidence": "Remind me to buy stamps.",
                 "due": None, "explicit": True},
            ],
            "resolved": [
                {"id": passport_id, "status": "completed", "evidence": "I renewed my passport!"},
                {"id": portal_id, "status": "cancelled", "evidence": "Cancel the portal check too"},
            ],
        })
        items.mark_dirty("s1")
        res2 = extraction.scan_session("s1")
        self.assertEqual(res2["status"], "ok")
        self.assertEqual(res2["messages"], 2)
        self.assertEqual(len(calls2), 1)
        self.assertNotIn("INITIAL_TOKEN", calls2[0])
        self.assertIn("FOLLOWUP_TOKEN", calls2[0])
        self.assertIn("Existing open items tracked earlier in this same session", calls2[0])
        # Never expose "delivered" status to LLM so it isn't misread as completed.
        self.assertNotIn('"delivered"', calls2[0])
        self.assertEqual(
            res2["resolved"],
            [{"id": passport_id, "status": "done"}, {"id": portal_id, "status": "cancelled"}],
        )

        by_id = {r["id"]: r for r in self._items()}
        self.assertEqual(by_id[passport_id]["status"], "done")
        self.assertEqual(by_id[portal_id]["status"], "cancelled")
        self.assertEqual(by_id[dentist_id]["status"], "open")
        self.assertEqual(len(by_id), 4)
        self.assertEqual(items.dirty_list(), [])

    def test_single_user_followup_reconciles_when_tracked_items_exist(self):
        turn1 = [
            {"role": "user", "content": "I will pay the water bill tonight."},
            {"role": "assistant", "content": "Got it."},
        ]
        transcripts.export_messages = lambda _sid: (list(turn1), True)
        self._install_llm(lambda _p, _n: {
            "items": [
                {"kind": "commitment", "topic": "water bill",
                 "text": "The user will pay the water bill tonight.",
                 "evidence": "I will pay the water bill tonight.",
                 "due": "2026-12-07", "explicit": True},
            ]
        })
        extraction.scan_session("s1")
        item_id = self._items()[0]["id"]

        turn2 = turn1 + [{"role": "user", "content": "Paid the water bill just now."}]
        transcripts.export_messages = lambda _sid: (list(turn2), True)
        self._install_llm(lambda _p, _n: {
            "items": [],
            "resolved": [{"id": item_id, "status": "done", "evidence": "Paid the water bill just now."}],
        })
        res2 = extraction.scan_session("s1")
        self.assertEqual(res2["status"], "ok")
        self.assertEqual(res2["messages"], 1)
        self.assertEqual(self._items()[0]["status"], "done")

    def test_item_resolved_and_re_extracted_in_one_reply_stays_closed(self):
        bill = {"kind": "commitment", "topic": "water bill",
                "text": "The user will pay the water bill tonight.",
                "evidence": "I will pay the water bill tonight.",
                "due": "2026-12-07", "explicit": True}
        turn1 = [
            {"role": "user", "content": "I will pay the water bill tonight."},
            {"role": "assistant", "content": "Got it."},
        ]
        transcripts.export_messages = lambda _sid: (list(turn1), True)
        self._install_llm(lambda _p, _n: {"items": [bill]})
        extraction.scan_session("s1")
        item_id = self._items()[0]["id"]

        turn2 = turn1 + [{"role": "user", "content": "Paid the water bill just now."}]
        transcripts.export_messages = lambda _sid: (list(turn2), True)
        self._install_llm(lambda _p, _n: {
            "items": [bill],
            "resolved": [{"id": item_id, "status": "done", "evidence": "Paid the water bill just now."}],
        })
        result = extraction.scan_session("s1")
        self.assertEqual(result["duplicates_skipped"], 1)
        self.assertEqual([i["status"] for i in self._items()], ["done"])

    def test_rejects_cross_session_unknown_invalid_and_already_closed_ids(self):
        conn = store.connect()
        try:
            with conn:
                conn.execute(
                    "INSERT INTO items(kind, topic, text, evidence, explicit, session_id, created_at, status)"
                    " VALUES('commitment', 's1 open', 'S1 open task', 'ev1', 1, 's1', 1.0, 'open')"
                )
                conn.execute(
                    "INSERT INTO items(kind, topic, text, evidence, explicit, session_id, created_at, status)"
                    " VALUES('commitment', 's1 done', 'S1 done task', 'ev2', 1, 's1', 1.0, 'done')"
                )
                conn.execute(
                    "INSERT INTO items(kind, topic, text, evidence, explicit, session_id, created_at, status)"
                    " VALUES('commitment', 's2 open', 'S2 open task', 'ev3', 1, 's2', 1.0, 'open')"
                )
        finally:
            conn.close()

        items_before = {r["topic"]: r["id"] for r in self._items()}
        s1_open_id = items_before["s1 open"]
        s1_done_id = items_before["s1 done"]
        s2_open_id = items_before["s2 open"]

        msgs = [
            {"role": "user", "content": "Thanks, all good."},
            {"role": "assistant", "content": "Glad to hear it."},
        ]
        transcripts.export_messages = lambda _sid: (list(msgs), True)
        calls = self._install_llm(lambda _p, _n: {
            "items": [],
            "resolved": [
                {"id": s2_open_id, "status": "done", "evidence": "all good"},
                {"id": s1_done_id, "status": "cancelled", "evidence": "all good"},
                {"id": 999999, "status": "done", "evidence": "all good"},
                {"id": True, "status": "done", "evidence": "all good"},
                {"id": s1_open_id, "status": "open", "evidence": "all good"},
                {"id": s1_open_id, "status": "done"},
                {"id": s1_open_id, "status": "done", "evidence": "I finished s1 open task."},
            ],
        })
        res = extraction.scan_session("s1")
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["resolved"], [])
        # Closed and other-session items must not appear in prompt candidate scope.
        self.assertNotIn("S1 done task", calls[0])
        self.assertNotIn("S2 open task", calls[0])

        by_topic = {r["topic"]: r["status"] for r in self._items()}
        self.assertEqual(by_topic["s1 open"], "open")
        self.assertEqual(by_topic["s1 done"], "done")
        self.assertEqual(by_topic["s2 open"], "open")

    def test_concurrent_manual_close_during_llm_call_is_not_overwritten(self):
        conn = store.connect()
        try:
            with conn:
                conn.execute(
                    "INSERT INTO items(kind, topic, text, evidence, explicit, session_id, created_at, status)"
                    " VALUES('commitment', 'passport', 'Renew passport', 'ev', 1, 's1', 1.0, 'open')"
                )
        finally:
            conn.close()
        item_id = self._items()[0]["id"]

        transcripts.export_messages = lambda _sid: ([
            {"role": "user", "content": "Cancel that passport reminder."},
            {"role": "assistant", "content": "Cancelled."},
        ], True)

        def responder(_prompt, _n):
            items.close_item(item_id, "done")
            return {"items": [], "resolved": [
                {"id": item_id, "status": "cancelled", "evidence": "Cancel that passport reminder."},
            ]}

        self._install_llm(responder)
        res = extraction.scan_session("s1")
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["resolved"], [])
        self.assertEqual(self._items()[0]["status"], "done")

    def test_dirty_retry_superseded_and_atomic_rollback_on_reconciliation(self):
        conn = store.connect()
        try:
            with conn:
                conn.execute(
                    "INSERT INTO items(kind, topic, text, evidence, explicit, session_id, created_at, status)"
                    " VALUES('commitment', 'passport', 'Renew passport', 'ev1', 1, 's1', 1.0, 'open')"
                )
        finally:
            conn.close()
        item_id = self._items()[0]["id"]
        items.mark_dirty("s1")

        transcripts.export_messages = lambda _sid: ([
            {"role": "user", "content": "I renewed my passport."},
            {"role": "assistant", "content": "Great."},
        ], True)

        # 1. parse_error keeps dirty and leaves tracked item open.
        self._install_llm(lambda _p, _n: "not json")
        r_parse = extraction.scan_session("s1")
        self.assertEqual(r_parse["status"], "parse_error")
        self.assertEqual(items.dirty_list(), [])  # kept, but backing off
        self.assertEqual(self._queued(), [("s1", 1)])
        self.assertEqual(self._items()[0]["status"], "open")
        items.mark_dirty("s1")  # the session ending again makes it due at once
        self.assertEqual(self._queued(), [("s1", 0)])

        # 2. New session end during in-flight LLM call supersedes and keeps item open.
        def supersede_responder(_p, _n):
            items.mark_dirty("s1")
            return {"items": [], "resolved": [
                {"id": item_id, "status": "done", "evidence": "I renewed my passport."},
            ]}

        self._install_llm(supersede_responder)
        before = items.dirty_list()[0]["ended_at"]
        r_sup = extraction.scan_session("s1", expected_ended_at=before)
        self.assertEqual(r_sup["status"], "superseded")
        self.assertGreater(items.dirty_list()[0]["ended_at"], before)
        self.assertEqual(self._items()[0]["status"], "open")

        # 3. Trigger failure on dirty delete rolls back both resolved update and insert.
        conn = store.connect()
        try:
            conn.execute(
                "CREATE TRIGGER fail_dirty_del BEFORE DELETE ON dirty"
                " BEGIN SELECT RAISE(ABORT, 'boom'); END"
            )
        finally:
            conn.close()
        self._install_llm(lambda _p, _n: {
            "items": [
                {"kind": "commitment", "topic": "dentist",
                 "text": "Call dentist", "evidence": "Call dentist tomorrow",
                 "due": None, "explicit": True},
            ],
            "resolved": [{"id": item_id, "status": "done", "evidence": "I renewed my passport."}],
        })
        r_err = extraction.scan_session("s1")
        self.assertEqual(r_err["status"], "store_error")
        self.assertEqual(len(self._items()), 1)
        self.assertEqual(self._items()[0]["status"], "open")

    def test_generic_quote_cross_session_and_same_session_distinct_tasks_kept(self):
        # Cross-session identical generic quote "Remind me tomorrow" on same due date.
        transcripts.export_messages = lambda sid: (
            [{"role": "user", "content": f"Task for {sid}"},
             {"role": "assistant", "content": "Noted."}],
            True,
        )
        self._install_llm(lambda _p, n: {
            "items": [
                {"kind": "commitment", "topic": "passport",
                 "text": "The user will renew their passport tomorrow.",
                 "evidence": "Remind me tomorrow", "due": "2026-12-08", "explicit": True}
            ]
        })
        r1 = extraction.scan_session("s-a")
        self.assertEqual(r1["duplicates_skipped"], 0)

        self._install_llm(lambda _p, n: {
            "items": [
                {"kind": "commitment", "topic": "dentist",
                 "text": "The user will call the dentist tomorrow.",
                 "evidence": "Remind me tomorrow", "due": "2026-12-08", "explicit": True}
            ]
        })
        r2 = extraction.scan_session("s-b")
        self.assertEqual(r2["duplicates_skipped"], 0)

        # Independent tasks can share a quote, topic, and most of their words.
        self._install_llm(lambda _p, n: {
            "items": [
                {"kind": "commitment", "topic": "nginx",
                 "text": "The user will renew the nginx staging TLS cert tomorrow.",
                 "evidence": "Remind me tomorrow", "due": "2026-12-08", "explicit": True},
                {"kind": "commitment", "topic": "nginx",
                 "text": "The user will renew the nginx production TLS cert tomorrow.",
                 "evidence": "Remind me tomorrow", "due": "2026-12-08", "explicit": True},
            ]
        })
        r3 = extraction.scan_session("s-c")
        self.assertEqual(r3["duplicates_skipped"], 0)

        # Incremental scan in the SAME session s-c with another generic-quote task.
        transcripts.export_messages = lambda _sid: (
            [
                {"role": "user", "content": "Task 1"}, {"role": "assistant", "content": "Ok"},
                {"role": "user", "content": "Task 2"}, {"role": "assistant", "content": "Ok"},
            ],
            True,
        )
        self._install_llm(lambda _p, n: {
            "items": [
                {"kind": "commitment", "topic": "groceries",
                 "text": "The user will buy oat milk tomorrow.",
                 "evidence": "Remind me tomorrow", "due": "2026-12-08", "explicit": True},
            ]
        })
        r4 = extraction.scan_session("s-c")
        self.assertEqual(r4["duplicates_skipped"], 0)
        self.assertEqual(len(self._items()), 5)

    def test_true_duplicates_and_legacy_rows_still_deduped_while_multitask_quote_kept(self):
        # Pre-existing legacy row with empty topic and null due.
        conn = store.connect()
        try:
            with conn:
                conn.execute(
                    "INSERT INTO items(kind, topic, text, evidence, due, explicit, session_id, created_at, status)"
                    " VALUES('commitment', '', 'The user will renew their passport.', 'Remind me tomorrow', NULL, 1, 's-legacy', 1.0, 'open')"
                )
        finally:
            conn.close()

        transcripts.export_messages = lambda _sid: ([
            {"role": "user", "content": "Remind me tomorrow"},
            {"role": "assistant", "content": "Ok."},
        ], True)
        # Same task repeated (even if topic was backfilled) -> skipped as duplicate.
        self._install_llm(lambda _p, _n: {
            "items": [
                {"kind": "commitment", "topic": "passport",
                 "text": "The user will renew their passport.",
                 "evidence": "Remind me tomorrow", "due": None, "explicit": True},
            ]
        })
        r_dup = extraction.scan_session("s-legacy")
        self.assertEqual(r_dup["duplicates_skipped"], 1)

        # Same task on a DIFFERENT due date -> NOT a duplicate.
        self._install_llm(lambda _p, _n: {
            "items": [
                {"kind": "commitment", "topic": "passport",
                 "text": "The user will renew their passport.",
                 "evidence": "Remind me tomorrow", "due": "2026-12-15", "explicit": True},
            ]
        })
        r_new_due = extraction.scan_session("s-other")
        self.assertEqual(r_new_due["duplicates_skipped"], 0)

        # Two independent tasks extracted from one multi-task quote -> both kept.
        ev_multi = "I'll update the router firmware tomorrow and also update the NAS backup script."
        transcripts.export_messages = lambda _sid: ([
            {"role": "user", "content": ev_multi},
            {"role": "assistant", "content": "Noted both."},
        ], True)
        self._install_llm(lambda _p, _n: {
            "items": [
                {"kind": "commitment", "topic": "router firmware",
                 "text": "The user will update the router firmware.",
                 "evidence": ev_multi, "due": "2026-12-08", "explicit": True},
                {"kind": "commitment", "topic": "nas backup",
                 "text": "The user will update the NAS backup script.",
                 "evidence": ev_multi, "due": "2026-12-08", "explicit": True},
            ]
        })
        r_multi = extraction.scan_session("s-multi")
        self.assertEqual(r_multi["duplicates_skipped"], 0)
        self.assertEqual(len(self._items()), 4)

    def test_eval_contract_parse_items_and_prompt_preserved(self):
        self.assertNotIn("resolved", extraction.PROMPT)
        items, parsed = extraction.parse_items(json.dumps({
            "items": [{"kind": "commitment", "topic": "tax", "text": "File taxes",
                       "evidence": "I will file taxes", "due": None, "explicit": True}],
            "resolved": [{"id": 1, "status": "done"}],
        }))
        self.assertTrue(parsed)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["topic"], "tax")


if __name__ == "__main__":
    unittest.main()

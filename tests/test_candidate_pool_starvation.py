"""Regression tests for gate candidate pool eligibility and starvation fixes.

Covers:
- Cooldown-blocked topics cannot starve older eligible or due candidates out of
  `engine.compose` / `topics.OpenItemSelector`.
- Newer ineligible (cooldown-blocked or snoozed) same-topic rows cannot hide
  older eligible/due rows on the same topic, both via `OpenItemSelector`
  and direct `gate.choose_and_compose`.
- Real calendar due-today/overdue dates override cooldown while future and
  malformed due strings do not.
- Unicode case/whitespace and symbol topics stay consistent across cooldown
  and pool dedupe.
- Keyset paging skips across pages of ineligible rows without shifting on
  concurrent writes.
- Combined and JEV gate callers both receive the eligible candidate pool.
"""
from __future__ import annotations

import importlib
import importlib.util
import json
import os
import shutil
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
        PKG_NAME, ROOT / "__init__.py", submodule_search_locations=[str(ROOT)]
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[PKG_NAME] = mod
    spec.loader.exec_module(mod)
    return mod


_load_package()
clock = importlib.import_module(f"{PKG_NAME}.core.clock")
config = importlib.import_module(f"{PKG_NAME}.core.config")
engine = importlib.import_module(f"{PKG_NAME}.core.engine")
gate = importlib.import_module(f"{PKG_NAME}.core.gate")
items = importlib.import_module(f"{PKG_NAME}.core.items")
signals = importlib.import_module(f"{PKG_NAME}.core.signals")
store = importlib.import_module(f"{PKG_NAME}.core.store")
topics = importlib.import_module(f"{PKG_NAME}.core.topics")

CHICAGO = ZoneInfo("America/Chicago")
NOW_DT = datetime(2026, 12, 7, 10, 0, tzinfo=CHICAGO)
DAY = "2026-12-07"


def recent_distinct_items(limit):
    """The bounded, deduplicated open-item pool the gate sees."""
    with store.opened() as conn:
        return list(topics.OpenItemSelector(conn, clock.now()).select(
            items.iter_items("open"), limit))


def compose(**settings_kw):
    return engine.compose(config.Settings(**settings_kw), limit=8)


class _FakeAux:
    """Hermetic replacement for agent.auxiliary_client.call_llm."""

    def __init__(self, reply):
        self.reply = reply
        self.calls = []

    def install(self):
        self.calls = []
        mod = types.ModuleType("agent.auxiliary_client")
        mod.call_llm = self._call
        sys.modules.setdefault("agent", types.ModuleType("agent"))
        sys.modules["agent.auxiliary_client"] = mod

    def _call(self, task=None, messages=None, **_kw):
        self.calls.append(messages)
        content = self.reply if isinstance(self.reply, str) else json.dumps(self.reply)
        return {"choices": [{"message": {"content": content}}]}

    def context(self):
        prompt = self.calls[-1][0]["content"]
        return json.loads(prompt.split("Context JSON:\n", 1)[1])


def _make_item(item_id, topic, *, due=None, kind="commitment", text="t", snooze_until=0):
    return {
        "id": item_id, "kind": kind, "topic": topic, "text": text,
        "evidence": "e", "due": due, "explicit": True,
        "session_id": "s1", "created_at": 0, "status": "open",
        "snooze_until": snooze_until,
    }


class TestCandidatePoolStarvation(unittest.TestCase):
    def setUp(self):
        self._prev_home = os.environ.get("HERMES_HOME")
        self._prev_aux = sys.modules.get("agent.auxiliary_client")
        self._prev_gatherers = (
            signals.gather_mnemosyne_memories,
            signals.gather_past_session_topics,
            signals.gather_vault_signals,
            signals.gather_local_signals,
        )
        self.tmp = tempfile.mkdtemp(prefix="pulse-starvation-test-")
        os.environ["HERMES_HOME"] = self.tmp
        signals.gather_mnemosyne_memories = lambda *a, **k: []
        signals.gather_past_session_topics = lambda *a, **k: []
        signals.gather_vault_signals = lambda *a, **k: []
        signals.gather_local_signals = lambda *a, **k: []

    def tearDown(self):
        (signals.gather_mnemosyne_memories,
         signals.gather_past_session_topics,
         signals.gather_vault_signals,
         signals.gather_local_signals) = self._prev_gatherers
        if self._prev_aux is None:
            sys.modules.pop("agent.auxiliary_client", None)
        else:
            sys.modules["agent.auxiliary_client"] = self._prev_aux
        if self._prev_home is None:
            os.environ.pop("HERMES_HOME", None)
        else:
            os.environ["HERMES_HOME"] = self._prev_home
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _insert_item(self, *, topic, status="open", last_nudged_at=None,
                     kind="commitment", due=None, text="text", snooze_until=0):
        conn = store.connect()
        try:
            cur = conn.execute(
                "INSERT INTO items(kind, topic, text, evidence, due, explicit,"
                " session_id, created_at, status, last_nudged_at, snooze_until)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (kind, topic, text, "evidence", due, 1, "s1",
                 time.time(), status, last_nudged_at, snooze_until),
            )
            conn.commit()
            return cur.lastrowid
        finally:
            conn.close()

    def test_eight_nudged_topics_do_not_starve_older_due_candidate(self):
        now = time.time()
        # Oldest item: topic was nudged too, but this row is genuinely due today.
        due_id = self._insert_item(
            topic="tax filing", due=DAY, text="File quarterly taxes today",
        )
        self._insert_item(
            topic="tax filing", status="delivered", last_nudged_at=now,
        )
        # Newer 8 distinct topics, all recently nudged and without due dates.
        for idx in range(8):
            topic = f"cooled topic {idx}"
            self._insert_item(topic=topic, status="delivered", last_nudged_at=now)
            self._insert_item(topic=topic, due=None)

        fake = _FakeAux({
            "send": True, "score": 9, "chosen_index": 0,
            "reason": "due today", "message": "Friendly reminder on your taxes today.",
        })
        fake.install()
        with patch.object(clock, "now", return_value=NOW_DT):
            digest = compose(serendipity_enabled=False)

        self.assertEqual(digest["status"], "ok")
        self.assertEqual(digest["item_ids"], [due_id])
        topics = [c.get("topic") for c in fake.context()["candidates"]]
        self.assertEqual(topics, ["tax filing"])

    def test_cooldown_topics_across_pages_do_not_starve_older_eligible_topic(self):
        now = time.time()
        older_id = self._insert_item(topic="home studio", text="Hang acoustic panels")
        # 70 rows across 10 recently nudged topics (>1 64-row keyset page).
        for idx in range(10):
            self._insert_item(
                topic=f"recent theme {idx}", status="delivered", last_nudged_at=now,
            )
        for idx in range(70):
            self._insert_item(topic=f"recent theme {idx % 10}", due="2026-12-09")

        with patch.object(clock, "now", return_value=NOW_DT):
            distinct = recent_distinct_items(limit=8)
            fake = _FakeAux({
                "send": True, "score": 8, "chosen_index": 0,
                "reason": "eligible", "message": "Did those acoustic panels go up?",
            })
            fake.install()
            digest = compose(serendipity_enabled=False)

        self.assertEqual([item["id"] for item in distinct], [older_id])
        self.assertEqual(digest["status"], "ok")
        self.assertEqual(digest["item_ids"], [older_id])

    def test_newer_ineligible_same_topic_does_not_hide_older_due_row(self):
        now = time.time()
        self._insert_item(
            topic="hawaii trip", status="delivered", last_nudged_at=now,
        )
        due_id = self._insert_item(
            topic="hawaii trip", due=DAY, text="Confirm airport shuttle",
        )
        # Newer snoozed row (even though due) + newer cooldown-blocked row.
        snoozed_id = self._insert_item(
            topic="hawaii trip", due=DAY, snooze_until=now + 86400,
        )
        future_id = self._insert_item(
            topic="hawaii trip", due="2026-12-08",
        )
        plain_id = self._insert_item(
            topic="hawaii trip", due=None,
        )

        with patch.object(clock, "now", return_value=NOW_DT):
            distinct = recent_distinct_items(limit=8)
            fake = _FakeAux({
                "send": True, "score": 8, "chosen_index": 0,
                "reason": "due today", "message": "Did you confirm the airport shuttle?",
            })
            fake.install()
            digest = compose(serendipity_enabled=False)

        self.assertEqual([item["id"] for item in distinct], [due_id])
        self.assertEqual(digest["item_ids"], [due_id])

        # Direct choose_and_compose caller receives the same protection.
        fake2 = _FakeAux({
            "send": True, "score": 8, "chosen_index": 0,
            "reason": "due today", "message": "Shuttle check-in.",
        })
        fake2.install()
        conn = store.connect()
        try:
            direct = gate.choose_and_compose(
                conn,
                Path(self.tmp),
                [
                    _make_item(plain_id, "hawaii trip", due=None),
                    _make_item(future_id, "hawaii trip", due="2026-12-08"),
                    _make_item(snoozed_id, "hawaii trip", due=DAY, snooze_until=now + 86400),
                    _make_item(due_id, "hawaii trip", due=DAY, text="Confirm airport shuttle"),
                ],
                NOW_DT,
                serendipity_enabled=False,
            )
        finally:
            conn.close()
        self.assertEqual(direct["status"], "ok")
        self.assertEqual(direct["item_ids"], [due_id])

    def test_newer_eligible_same_topic_still_wins_over_older_eligible_row(self):
        older_id = self._insert_item(topic="road trip", due=DAY, text="older")
        newer_id = self._insert_item(topic="road trip", due=None, text="newer")

        with patch.object(clock, "now", return_value=NOW_DT):
            distinct = recent_distinct_items(limit=8)
        self.assertEqual([item["id"] for item in distinct], [newer_id])
        self.assertNotIn(older_id, [item["id"] for item in distinct])

    def test_real_due_today_and_overdue_override_cooldown_while_invalid_and_future_do_not(self):
        now = time.time()
        self._insert_item(topic="taxes", status="delivered", last_nudged_at=now)
        conn = store.connect()
        try:
            selector_items = [
                ("2026-12-07", True),
                ("2026-12-07T18:30", True),
                ("2026-12-06", True),
                ("2026-12-06T23:59", True),
                ("2026-12-08", False),
                ("2026-12-08T08:00", False),
                ("2026-02-30", False),
                ("2026-13-01", False),
                ("2026-12-07T25:00", False),
                ("12/07/2026", False),
                ("ASAP", False),
                ("2026", False),
                ("-", False),
                ("", False),
                (None, False),
            ]
            for idx, (due_val, expected) in enumerate(selector_items, 1):
                with self.subTest(due=due_val):
                    selector = topics.OpenItemSelector(conn, NOW_DT, now=now)
                    self.assertEqual(
                        selector.is_eligible(_make_item(idx, "taxes", due=due_val)),
                        expected,
                    )
        finally:
            conn.close()

    def test_unicode_case_whitespace_and_symbol_topics_consistent(self):
        now = time.time()
        # Non-ASCII cased topic with NBSP nudged -> must cool down Unicode variants.
        self._insert_item(topic="\xa0Übung\xa0", status="delivered", last_nudged_at=now)
        self._insert_item(topic="C++", status="delivered", last_nudged_at=now)
        self._insert_item(topic="🔥", status="delivered", last_nudged_at=now)

        # Ineligible cooled rows:
        self._insert_item(topic="übung")
        self._insert_item(topic="ÜBUNG")
        self._insert_item(topic="c++")
        self._insert_item(topic="🔥")

        # Eligible distinct topics (including symbol & Unicode distinctions):
        cpp_due = self._insert_item(topic="C++", due="2026-12-06")
        csharp_id = self._insert_item(topic="C#")
        c_id = self._insert_item(topic="C")
        drop_id = self._insert_item(topic="💧")
        kyoto_id = self._insert_item(topic="京都 hotel")

        with patch.object(clock, "now", return_value=NOW_DT):
            distinct = recent_distinct_items(limit=8)

        self.assertEqual(
            [item["id"] for item in distinct],
            [kyoto_id, drop_id, c_id, csharp_id, cpp_due],
        )

    def test_keyset_paging_skips_cooled_page_without_shifting_on_writes(self):
        now = time.time()
        eligible_id = self._insert_item(topic="eligible older topic")
        boundary_id = self._insert_item(topic="")  # older page boundary empty topic
        for idx in range(8):
            self._insert_item(
                topic=f"cooled page topic {idx}", status="delivered", last_nudged_at=now,
            )
        # 64 cooled rows fill page 1 completely so page 2 holds boundary_id and eligible_id.
        for idx in range(64):
            self._insert_item(topic=f"cooled page topic {idx % 8}")

        real_recent_items = items.recent_items
        calls = {"count": 0}

        def inserting_recent_items(*args, **kwargs):
            rows = real_recent_items(*args, **kwargs)
            calls["count"] += 1
            if calls["count"] == 1:
                self._insert_item(topic="cooled page topic 0")
            return rows

        with patch.object(clock, "now", return_value=NOW_DT), \
             patch.object(items, "recent_items", side_effect=inserting_recent_items):
            distinct = recent_distinct_items(limit=8)

        self.assertGreaterEqual(calls["count"], 2)
        self.assertEqual([item["id"] for item in distinct], [boundary_id, eligible_id])

    def test_jev_caller_receives_older_due_candidate_past_cooldown(self):
        now = time.time()
        due_id = self._insert_item(
            topic="tax filing", due=DAY, text="Send quarterly payment",
        )
        self._insert_item(topic="tax filing", status="delivered", last_nudged_at=now)
        # Newer ineligible same-topic row + 8 newer cooldown-blocked topics.
        self._insert_item(topic="tax filing", due=None)
        for idx in range(8):
            topic = f"jev cooled {idx}"
            self._insert_item(topic=topic, status="delivered", last_nudged_at=now)
            self._insert_item(topic=topic)

        seen_states = []

        def fake_decide(state, _policy):
            seen_states.append(state)
            return {
                "action": "rank",
                "answers": {
                    # JEV_RUBRIC levels: 0->1, 1->6, 2->7, 3->8, 4->9, 5->10.
                    "quality_0": {"p": {"3": 0.9, "0": 0.1}},
                },
            }

        fake_writer = _FakeAux("Did you get that quarterly tax payment sent off today?")
        fake_writer.install()
        with patch.object(clock, "now", return_value=NOW_DT), \
             patch.object(gate, "jev_decider", return_value=fake_decide):
            # JEV is selected by the jev_gate_enabled setting (no config.yaml read).
            digest = compose(serendipity_enabled=False, jev_gate_enabled=True)

        self.assertEqual(digest["status"], "ok")
        self.assertEqual(digest["item_ids"], [due_id])
        self.assertEqual(len(seen_states), 1)
        self.assertEqual(
            [c["topic"] for c in seen_states[0]["candidates"]],
            ["tax filing"],
        )
        self.assertEqual(seen_states[0]["candidates"][0]["due"], DAY)

    def test_serendipity_signals_still_run_when_all_open_items_cooled_down(self):
        now = time.time()
        self._insert_item(topic="hawaii trip", status="delivered", last_nudged_at=now)
        self._insert_item(topic="hawaii trip")

        fake = _FakeAux({
            "send": True, "score": 8, "chosen_index": 0,
            "reason": "dormant memory", "message": "Still thinking about analog synths?",
        })
        fake.install()
        with patch.object(clock, "now", return_value=NOW_DT), \
             patch.object(
                 signals,
                 "gather_mnemosyne_memories",
                 return_value=[{
                     "signal_key": "mem:42",
                     "date": "2026-10-01",
                     "text": "User was curious about analog synths.",
                 }],
             ):
            digest = compose(serendipity_enabled=True)

        self.assertEqual(digest["status"], "ok")
        self.assertEqual(digest["signal_key"], "mem:42")
        self.assertEqual(len(fake.context()["candidates"]), 1)


if __name__ == "__main__":
    unittest.main()

"""Deterministic regressions for fresh delivery verification and scoped scan exclusion."""
from __future__ import annotations

import importlib
import importlib.util
import json
import os
import sqlite3
import sys
import tempfile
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


pkg = _load_package()
clock = importlib.import_module(f"{PKG_NAME}.core.clock")
config = importlib.import_module(f"{PKG_NAME}.core.config")
engine = importlib.import_module(f"{PKG_NAME}.core.engine")
planner = importlib.import_module(f"{PKG_NAME}.core.planner")
host = importlib.import_module(f"{PKG_NAME}.core.host")
paths = importlib.import_module(f"{PKG_NAME}.core.paths")
runtime = importlib.import_module(f"{PKG_NAME}.core.runtime")
signals = importlib.import_module(f"{PKG_NAME}.core.signals")
store = importlib.import_module(f"{PKG_NAME}.core.store")
transcripts = importlib.import_module(f"{PKG_NAME}.core.transcripts")
NOW_DT = datetime(2026, 12, 8, 12, 0, tzinfo=ZoneInfo("America/Chicago"))


def run_tick(*, inject=None, push_send=None, scan_limit=3, **settings_kw):
    return engine.tick(config.Settings(**settings_kw), inject=inject,
                       push_send=push_send, scan_limit=scan_limit)


class TestDeliveryAndExclusionRegressions(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="pulse-lite-delivery-test-")
        self.addCleanup(tmp.cleanup)
        self.tmp = tmp.name
        for patcher in (
            patch.dict(os.environ, {"HERMES_HOME": self.tmp}),
            patch.object(runtime, "CTX", None),
            patch.object(host, "ROUTE_VERIFY_SECONDS", 0.15),
            patch.object(host, "ROUTE_POLL_SECONDS", 0.02),
            patch.object(signals, "gather_memories", lambda *a, **k: []),
            patch.object(signals, "gather_vault_signals", lambda *a, **k: []),
            patch.object(signals, "gather_local_signals", lambda *a, **k: []),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.session_key = "agent:daily:local:dm:s1"
        self.session_id = "s1"
        self._init_full_state_db()
        host.set_home(self.session_key)

    def _patch(self, target, name, value):
        patcher = patch.object(target, name, value)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _state_db_path(self) -> Path:
        return Path(self.tmp) / "state.db"

    def _init_full_state_db(self) -> None:
        conn = sqlite3.connect(str(self._state_db_path()))
        try:
            conn.execute(
                "CREATE TABLE sessions(id TEXT PRIMARY KEY, session_key TEXT, source TEXT)"
            )
            conn.execute(
                "CREATE TABLE messages("
                " id INTEGER PRIMARY KEY AUTOINCREMENT,"
                " session_id TEXT NOT NULL,"
                " role TEXT NOT NULL,"
                " content TEXT,"
                " timestamp REAL NOT NULL DEFAULT 1700000000,"
                " platform_message_id TEXT,"
                " display_kind TEXT,"
                " message_uid TEXT)"
            )
            conn.execute(
                "INSERT INTO sessions(id, session_key, source) VALUES(?, ?, 'local')",
                (self.session_id, self.session_key),
            )
            conn.commit()
        finally:
            conn.close()

    def _insert_state_message(
        self,
        content: str,
        *,
        session_id: str = "",
        role: str = "user",
        platform_message_id: str | None = None,
        display_kind: str | None = None,
        message_uid: str | None = None,
    ) -> int:
        conn = sqlite3.connect(str(self._state_db_path()))
        try:
            cur = conn.execute(
                "INSERT INTO messages(session_id, role, content, platform_message_id, display_kind, message_uid)"
                " VALUES(?, ?, ?, ?, ?, ?)",
                (
                    session_id or self.session_id,
                    role,
                    content,
                    platform_message_id,
                    display_kind,
                    message_uid,
                ),
            )
            conn.commit()
            return int(cur.lastrowid)
        finally:
            conn.close()

    def test_plain_text_ui_preserved_and_prior_history_does_not_count_as_fresh_delivery(self):
        nudge = (
            "Did you get a chance to check your Hawaii itinerary and book the Kona coffee stop "
            "before the weekend rush hits?"
        )
        # Pre-existing identical nudge + 80-char prefix match already in history.
        self._insert_state_message(
            nudge,
            platform_message_id=json.dumps(["plugin", "pulse-lite", self.session_key, "old-uuid"]),
            display_kind="internal_notification",
            message_uid="uid-old",
        )
        captured_payloads = []
        runtime.CTX = types.SimpleNamespace(
            inject_message=lambda payload, session_key="": captured_payloads.append((payload, session_key)) or True
        )
        self._patch(clock, "now", lambda: NOW_DT)
        self._patch(engine, "compose", lambda *_a, **_kw: {
            "status": "ok",
            "count": 1,
            "text": nudge,
            "move_id": 1, "thread_id": 1,
            "score": 9,
        })
        pushed = []
        result = run_tick(
            inject=runtime.injector(),
            allow_bot_chat_fallback=False,
            spontaneous_jitter=False,
            push_send=lambda text: pushed.append(text) or True,
        )
        self.assertEqual(captured_payloads, [(nudge, self.session_key)])
        self.assertEqual(result["status"], "pushed")
        self.assertEqual(pushed, [nudge])

    def test_80_char_prefix_match_with_different_suffix_is_rejected(self):
        prefix = "A" * 90
        nudge = prefix + " — did you finish booking?"
        wrong_suffix = prefix + " — completely different question."
        self._insert_state_message(wrong_suffix)

        def inject_different_suffix(_payload, session_key=""):
            self._insert_state_message(
                wrong_suffix,
                platform_message_id=json.dumps(["plugin", "pulse-lite", session_key, "wrong"]),
                display_kind="internal_notification",
                message_uid="uid-wrong",
            )
            return True

        runtime.CTX = types.SimpleNamespace(inject_message=inject_different_suffix)
        outcome = runtime.injector()(nudge)
        self.assertIs(outcome, host.InjectionOutcome.UNAVAILABLE)

    def test_concurrent_human_message_with_same_text_is_not_mistaken_for_plugin_delivery(self):
        nudge = "Checking on the dentist appointment."

        def inject_unrouted_while_human_chats(payload, session_key=""):
            # Real human chat happens to contain the exact same text during the poll window.
            self._insert_state_message(
                payload,
                platform_message_id="human-msg-abc123",
                display_kind=None,
                message_uid="uid-human-1",
            )
            self._insert_state_message(payload, message_uid="uid-human-2")
            return True

        runtime.CTX = types.SimpleNamespace(inject_message=inject_unrouted_while_human_chats)
        outcome = runtime.injector()(nudge)
        self.assertIs(outcome, host.InjectionOutcome.UNAVAILABLE)
        conn = store.connect()
        try:
            rows = conn.execute("SELECT session_id, row_id FROM injected_messages").fetchall()
            self.assertEqual(rows, [])
        finally:
            conn.close()

    def test_durable_gateway_metadata_verified_and_recorded_when_human_and_plugin_coexist(self):
        nudge = "Checking on the dentist appointment."
        # Prior human message + concurrent human message with same text; only the plugin row counts.
        self._insert_state_message(nudge, platform_message_id="human-old", message_uid="uid-old")
        plugin_pmid = json.dumps(["plugin", "pulse-lite", self.session_key, "fresh-nonce"])

        def inject_with_concurrent_human(payload, session_key=""):
            self._insert_state_message(
                payload,
                platform_message_id="human-concurrent",
                display_kind=None,
                message_uid="uid-human",
            )
            self._insert_state_message(
                payload,
                platform_message_id=plugin_pmid,
                display_kind="internal_notification",
                message_uid="uid-plugin-fresh",
            )
            return True

        runtime.CTX = types.SimpleNamespace(inject_message=inject_with_concurrent_human)
        outcome = runtime.injector()(nudge)
        self.assertIs(outcome, host.InjectionOutcome.DELIVERED)

        conn = store.connect()
        try:
            rows = conn.execute(
                "SELECT session_id, row_id, platform_message_id, message_uid, session_key"
                " FROM injected_messages"
            ).fetchall()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0][0], self.session_id)
            self.assertEqual(rows[0][1], 3)
            self.assertEqual(rows[0][2], plugin_pmid)
            self.assertEqual(rows[0][3], "uid-plugin-fresh")
            self.assertEqual(rows[0][4], self.session_key)
        finally:
            conn.close()

    def test_suppression_is_scoped_to_injected_row_and_session_never_blacklists_text(self):
        nudge = "Did you renew your passport?"
        plugin_pmid = json.dumps(["plugin", "pulse-lite", self.session_key, "nonce-1"])
        transcripts.record_injected({
            "session_id": "s1",
            "row_id": 10,
            "platform_message_id": plugin_pmid,
            "message_uid": "uid-10",
            "session_key": self.session_key,
        })

        # Same session: row 10 is the injected nudge (+ assistant reply row 11),
        # while row 12 is a later genuine user message with the exact same text!
        s1_messages = [
            {
                "id": 10,
                "session_id": "s1",
                "role": "user",
                "content": nudge,
                "platform_message_id": plugin_pmid,
                "display_kind": "internal_notification",
                "message_uid": "uid-10",
            },
            {
                "id": 11,
                "session_id": "s1",
                "role": "assistant",
                "content": "Let me know if you want a reminder tomorrow.",
            },
            {
                "id": 12,
                "session_id": "s1",
                "role": "user",
                "content": nudge,
                "platform_message_id": "human-msg-12",
                "message_uid": "uid-human-12",
            },
            {
                "id": 13,
                "session_id": "s1",
                "role": "assistant",
                "content": "Yes, you asked earlier — I will check next week.",
            },
        ]
        # Different session s2: even row id 10 with the same text must NOT be dropped!
        s2_messages = [
            {
                "id": 10,
                "session_id": "s2",
                "role": "user",
                "content": nudge,
                "platform_message_id": "human-msg-s2-10",
                "message_uid": "uid-s2-10",
            },
            {
                "id": 11,
                "session_id": "s2",
                "role": "assistant",
                "content": "Not yet, I will renew it Friday.",
            },
        ]

        state = sqlite3.connect(str(self._state_db_path()))
        try:
            state.executemany("INSERT OR IGNORE INTO sessions(id, session_key, source) VALUES(?, ?, 'local')",
                              [("s1", self.session_key), ("s2", "agent:other")])
            state.commit()
        finally:
            state.close()

        captured_prompts = []
        aux = types.ModuleType("agent.auxiliary_client")

        def fake_llm(**kw):
            captured_prompts.append(kw["messages"][0]["content"])
            return {"choices": [{"message": {"content": '{"threads": []}'}}]}

        aux.call_llm = fake_llm
        with patch.dict(sys.modules, {"agent": types.ModuleType("agent"), "agent.auxiliary_client": aux}):
            self._patch(transcripts, "export_messages",
                        lambda sid: (s1_messages if sid == "s1" else s2_messages, True))
            res_s1 = planner.scan_session("s1")
            res_s2 = planner.scan_session("s2")

        self.assertEqual(res_s1["status"], "ok")
        self.assertEqual(res_s1["messages"], 2)
        self.assertIn("Yes, you asked earlier", captured_prompts[0])
        self.assertNotIn("Let me know if you want a reminder tomorrow", captured_prompts[0])

        self.assertEqual(res_s2["status"], "ok")
        self.assertEqual(res_s2["messages"], 2)
        self.assertIn("Not yet, I will renew it Friday.", captured_prompts[1])

    def test_export_messages_preserves_hermes_durable_metadata_and_excludes_without_db_row(self):
        nudge = "Your Hawaii list has some tempting new additions."
        plugin_pmid = json.dumps(["plugin", "pulse-lite", self.session_key, "nonce-export"])
        stored = [
                    {
                        "id": 28958,
                        "session_id": "s-export",
                        "role": "user",
                        "content": nudge,
                        "timestamp": 1796784065.5,
                        "platform_message_id": plugin_pmid,
                        "display_kind": "internal_notification",
                        "message_uid": "7dde4f3d",
                    },
                    {
                        "id": 28959,
                        "session_id": "s-export",
                        "role": "assistant",
                        "content": "Any of those stand out?",
                        "timestamp": 1796784068.0,
                    },
                    {
                        "id": 28960,
                        "session_id": "s-export",
                        "role": "user",
                        "content": nudge,
                        "timestamp": 1796784100.0,
                        "platform_message_id": "4596b886",
                        "display_kind": None,
                        "message_uid": "ce07ca6a",
                    },
                    {
                        "id": 28961,
                        "session_id": "s-export",
                        "role": "assistant",
                        "content": "I will put Please Come Again on your Saturday plan.",
                        "timestamp": 1796784103.0,
                    },
        ]
        import contextlib
        import sys

        class Read:
            def __init__(self, view=None):
                self.view = view

        rows = [types.SimpleNamespace(as_wire_row=lambda m=m: m) for m in stored]
        reader = types.SimpleNamespace(messages=types.SimpleNamespace(
            read_transcript=lambda sid, request: rows if sid == "s-export" else ()))
        persistence = types.SimpleNamespace(TranscriptRead=Read,
                                            TranscriptView=types.SimpleNamespace(ALL="all"))
        with patch.dict(sys.modules, {"persistence": types.ModuleType("persistence"),
                                      "persistence.conversation": types.ModuleType("persistence.conversation"),
                                      "persistence.conversation.messages": persistence}), \
                patch.object(transcripts, "_reader", lambda: contextlib.nullcontext(reader)):
            exported, ok = transcripts.export_messages("s-export")
        self.assertTrue(ok)
        self.assertEqual(exported[0]["id"], 28958)
        self.assertEqual(exported[0]["session_id"], "s-export")
        self.assertEqual(exported[0]["platform_message_id"], plugin_pmid)
        self.assertEqual(exported[0]["display_kind"], "internal_notification")
        self.assertEqual(exported[0]["message_uid"], "7dde4f3d")

        # Even with an empty injected_messages table, durable Hermes gateway metadata
        # excludes the pulse-lite turn while keeping the later genuine human turn.
        kept = transcripts.exclude_injected(exported, session_id="s-export")
        self.assertEqual([m["id"] for m in kept], [28960, 28961])

        # Another plugin's gateway admission is not treated as pulse-lite's injection.
        other_plugin = {
            "id": 28962,
            "session_id": "s-export",
            "role": "user",
            "content": "Reminder from another plugin",
            "platform_message_id": json.dumps(["plugin", "front-desk", self.session_key, "other"]),
            "display_kind": "internal_notification",
        }
        kept_other = transcripts.exclude_injected([other_plugin], session_id="s-export")
        self.assertEqual([m["id"] for m in kept_other], [28962])

    def test_unreadable_state_db_defers_without_sending_a_second_copy(self):
        self._state_db_path().unlink()
        runtime.CTX = types.SimpleNamespace(inject_message=lambda *a, **k: True)
        self._patch(clock, "now", lambda: NOW_DT)
        self._patch(engine, "compose", lambda *_a, **_kw: {
            "status": "ok", "count": 1, "text": "Nudge when state db missing", "move_id": 1, "thread_id": 1,
        })
        pushed = []
        result = run_tick(inject=runtime.injector(), spontaneous_jitter=False,
                          push_send=lambda text: pushed.append(text) or True)
        self.assertEqual(result["status"], "deferred")
        self.assertEqual(result["detail"], host.INJECTION_UNVERIFIED_DETAIL)
        self.assertNotIn("digest", result)
        self.assertEqual(pushed, [])
        conn = store.connect()
        try:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM injected_messages").fetchone()[0], 0)
        finally:
            conn.close()

    def test_legacy_text_blacklist_is_preserved_but_does_not_filter_user_messages(self):
        conn = sqlite3.connect(str(paths.db_path()))
        try:
            conn.execute(
                "CREATE TABLE injected_nudges(text TEXT PRIMARY KEY, injected_at REAL NOT NULL)"
            )
            conn.execute(
                "INSERT INTO injected_nudges(text, injected_at) VALUES(?, ?)",
                ("Remember to stretch", 1700000000.0),
            )
            conn.commit()
        finally:
            conn.close()

        migrated = store.connect()
        try:
            tables = {
                r[0]
                for r in migrated.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            self.assertIn("injected_nudges", tables)
            self.assertIn("injected_messages", tables)
        finally:
            migrated.close()

        kept = transcripts.exclude_injected(
            [
                {"id": 1, "session_id": "s-other", "role": "user", "content": "Remember to stretch"},
                {"id": 2, "session_id": "s-other", "role": "assistant", "content": "Good idea!"},
            ],
            session_id="s-other",
        )
        self.assertEqual([m["id"] for m in kept], [1, 2])

    def test_minimal_schema_tui_injection_uses_fresh_rowid_and_excludes_only_that_row(self):
        # Simulate a minimal DB without platform_message_id/display_kind (e.g. TUI/legacy schema).
        db_file = self._state_db_path()
        db_file.unlink()
        conn = sqlite3.connect(str(db_file))
        try:
            conn.execute("CREATE TABLE sessions(id TEXT PRIMARY KEY, session_key TEXT)")
            conn.execute("CREATE TABLE messages(session_id TEXT, role TEXT, content TEXT)")
            conn.execute("INSERT INTO sessions VALUES('s1', ?)", (self.session_key,))
            conn.execute("INSERT INTO messages VALUES('s1', 'user', 'Check your passport')")
            conn.commit()
        finally:
            conn.close()

        def fake_tui_inject(payload, session_key=""):
            c = sqlite3.connect(str(db_file))
            try:
                c.execute("INSERT INTO messages VALUES('s1', 'user', ?)", (payload,))
                c.commit()
            finally:
                c.close()
            return True

        runtime.CTX = types.SimpleNamespace(inject_message=fake_tui_inject)
        self.assertIs(runtime.injector()("Check your passport"), host.InjectionOutcome.DELIVERED)

        # Only row 2 was injected; row 1 (earlier user message with identical text) and row 3 (later) stay!
        kept = transcripts.exclude_injected(
            [
                {"id": 1, "session_id": "s1", "role": "user", "content": "Check your passport"},
                {"id": 2, "session_id": "s1", "role": "user", "content": "Check your passport"},
                {"id": 200, "session_id": "s1", "role": "assistant", "content": "Synthetic reply"},
                {"id": 3, "session_id": "s1", "role": "user", "content": "Check your passport"},
            ],
            session_id="s1",
        )
        self.assertEqual([m["id"] for m in kept], [1, 3])


if __name__ == "__main__":
    unittest.main()


class PushSessionContextTest(unittest.TestCase):
    """A push is a standalone delivery: it never inherits the asking turn's
    or a stale session id, and it keeps the profile."""

    def setUp(self):
        import contextvars as cv
        self.session_id = cv.ContextVar("HERMES_SESSION_ID", default=None)
        self.profile = cv.ContextVar("HERMES_SESSION_PROFILE", default=None)
        self.session_id.set("asking-turn-session")
        self.profile.set("daily")
        self.seen = {}

    def send(self, session_context):
        import sys
        import types

        def send_message_tool(args):
            self.seen.update(session_id=self.session_id.get(), profile=self.profile.get(),
                             target=args["target"])
            return json.dumps({"success": True})

        gateway = types.ModuleType("gateway")
        gateway.session_context = session_context
        fakes = {
            "gateway": gateway,
            "gateway.session_context": session_context,
            "gateway.outbound": types.ModuleType("gateway.outbound"),
            "gateway.outbound.send": types.SimpleNamespace(send_message_tool=send_message_tool),
        }
        with patch.dict(sys.modules, fakes):
            self.assertTrue(host.push("hello"))
        self.assertEqual(self.seen, {"session_id": "", "profile": "daily", "target": "push"})
        self.assertEqual((self.session_id.get(), self.profile.get()), ("asking-turn-session", "daily"))

    def test_uses_the_hosts_delivery_mask(self):
        import contextlib
        import types

        @contextlib.contextmanager
        def mask_session_context():
            token = self.session_id.set("")
            try:
                yield
            finally:
                self.session_id.reset(token)

        self.send(types.SimpleNamespace(mask_session_context=mask_session_context))

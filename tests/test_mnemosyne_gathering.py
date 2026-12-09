"""Focused regression tests for serendipity.gather_mnemosyne_memories.

Tests API pagination, bounded work, API-first fallback, SQLite scope/global
handling, working_memory fallback when episodic_memory has only ineligible
rows, older SQLite schema compatibility, profile scoping / unknown-origin
policy, and importance/timestamp ordering. All tests use synthetic temp DBs
and mocked HTTP responses (never live data).
"""
from __future__ import annotations

import importlib
import importlib.util
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest
import urllib.error
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
PKG_NAME = "pulse_lite_under_test"


def _load_serendipity():
    if PKG_NAME not in sys.modules:
        spec = importlib.util.spec_from_file_location(
            PKG_NAME, ROOT / "__init__.py", submodule_search_locations=[str(ROOT)]
        )
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        sys.modules[PKG_NAME] = mod
        spec.loader.exec_module(mod)
    return importlib.import_module(f"{PKG_NAME}.serendipity")


serendipity = _load_serendipity()


def _make_item(
    mid: str,
    marker: str,
    *,
    session_id: str = "hermes_agent:hawaii:local:dm:1",
    scope: str = "session",
    timestamp: str = "2026-10-01T12:00:00",
    importance: object = 0.8,
    status: str | None = None,
    superseded_by: str | None = None,
    valid_until: str | None = None,
) -> dict:
    item = {
        "id": mid,
        "content": f"{marker} sufficiently detailed synthetic memory content",
        "source": "conversation",
        "timestamp": timestamp,
        "session_id": session_id,
        "importance": importance,
        "scope": scope,
    }
    if status is not None:
        item["status"] = status
    if superseded_by is not None:
        item["superseded_by"] = superseded_by
    if valid_until is not None:
        item["valid_until"] = valid_until
    return item


class _FakeResponse:
    def __init__(self, payload: dict):
        self._raw = json.dumps(payload).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        return self._raw


class TestMnemosyneGathering(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="pulse-mnemo-test-"))
        self.profile_home = self.tmp / "profiles" / "hawaii"
        self.profile_home.mkdir(parents=True)
        self._prev_url = os.environ.get("MNEMOSYNE_URL")
        os.environ["MNEMOSYNE_URL"] = "http://127.0.0.1:18765"

    def tearDown(self):
        if self._prev_url is None:
            os.environ.pop("MNEMOSYNE_URL", None)
        else:
            os.environ["MNEMOSYNE_URL"] = self._prev_url
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _db_path(self) -> Path:
        path = self.tmp / "mnemosyne" / "data" / "mnemosyne.db"
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def test_limit_zero_returns_empty_without_io(self):
        with patch.object(serendipity.urllib.request, "urlopen", side_effect=AssertionError("should not call API")):
            self.assertEqual(serendipity.gather_mnemosyne_memories(self.profile_home, limit=0), [])

    def test_api_paginates_past_other_profiles_and_ineligible_items(self):
        page1 = [
            _make_item(f"d-{i}", f"DAILY_{i}", session_id="hermes_agent:daily:local:dm:1", importance=0.95)
            for i in range(150)
        ] + [
            _make_item(f"fresh-{i}", f"FRESH_{i}", timestamp="2099-01-01T00:00:00", importance=0.95)
            for i in range(30)
        ] + [
            _make_item(f"low-{i}", f"LOW_{i}", importance=0.2)
            for i in range(20)
        ]
        page2 = [
            _make_item("h-1", "HAWAII_FIRST", importance=0.7, timestamp="2026-10-02T00:00:00"),
            _make_item("g-1", "GLOBAL_FROM_DAILY", session_id="hermes_agent:daily:local:dm:9", scope="global", importance=0.9, timestamp="2026-10-03T00:00:00"),
            _make_item("u-1", "UNKNOWN_ORIGIN", session_id="legacy_session_42", importance=0.8, timestamp="2026-10-01T00:00:00"),
        ]
        requested_urls: list[str] = []

        def fake_urlopen(req, timeout=2.0):
            requested_urls.append(req.full_url)
            if "offset=0" in req.full_url:
                return _FakeResponse({"items": page1})
            return _FakeResponse({"items": page2})

        with patch.object(serendipity.urllib.request, "urlopen", side_effect=fake_urlopen):
            results = serendipity.gather_mnemosyne_memories(self.profile_home, limit=5)

        self.assertEqual(len(requested_urls), 2)
        self.assertIn("sort=importance", requested_urls[0])
        self.assertIn("offset=0", requested_urls[0])
        self.assertIn("offset=200", requested_urls[1])
        self.assertEqual(
            [r["signal_key"] for r in results],
            ["mnemosyne:g-1", "mnemosyne:u-1", "mnemosyne:h-1"],
        )

    def test_api_bounded_when_server_ignores_offset_or_always_full(self):
        # Mock ignores offset and returns identical full page of ineligible rows.
        full_ineligible = [
            _make_item(f"d-{i}", f"DAILY_{i}", session_id="hermes_agent:daily:local:dm:1")
            for i in range(serendipity._MNEMOSYNE_API_PAGE_SIZE)
        ]
        calls = []

        def repeat_urlopen(req, timeout=2.0):
            calls.append(req.full_url)
            return _FakeResponse({"items": full_ineligible})

        with patch.object(serendipity.urllib.request, "urlopen", side_effect=repeat_urlopen):
            res = serendipity.gather_mnemosyne_memories(self.profile_home, limit=5)
        self.assertEqual(res, [])
        self.assertEqual(len(calls), 2)  # stops immediately once page 2 yields 0 new keys

        # Mock returns distinct ineligible items forever: stops at max pages cap.
        calls.clear()
        page_idx = {"n": 0}

        def endless_urlopen(req, timeout=2.0):
            calls.append(req.full_url)
            base = page_idx["n"] * serendipity._MNEMOSYNE_API_PAGE_SIZE
            page_idx["n"] += 1
            return _FakeResponse({
                "items": [
                    _make_item(f"d-{base + i}", f"DAILY_{base + i}", session_id="hermes_agent:daily:local:dm:1")
                    for i in range(serendipity._MNEMOSYNE_API_PAGE_SIZE)
                ]
            })

        with patch.object(serendipity.urllib.request, "urlopen", side_effect=endless_urlopen):
            res = serendipity.gather_mnemosyne_memories(self.profile_home, limit=5)
        self.assertEqual(res, [])
        self.assertEqual(len(calls), serendipity._MNEMOSYNE_API_MAX_PAGES)

    def test_repeated_api_page_falls_back_to_sqlite(self):
        with closing(sqlite3.connect(self._db_path())) as db, db:
            db.execute(
                "CREATE TABLE working_memory (id TEXT, content TEXT, session_id TEXT)"
            )
            db.execute(
                "INSERT INTO working_memory VALUES (?, ?, ?)",
                ("local", "An eligible older memory in SQLite", "agent:hawaii:old"),
            )
        page = {"items": [
            _make_item(f"foreign-{index}", "OTHER", session_id="agent:daily:1")
            for index in range(serendipity._MNEMOSYNE_API_PAGE_SIZE)
        ]}
        with patch.object(serendipity.urllib.request, "urlopen", return_value=_FakeResponse(page)):
            results = serendipity.gather_mnemosyne_memories(self.profile_home)
        self.assertEqual([item["signal_key"] for item in results], ["mnemosyne:local"])

    def test_api_importance_zero_excluded_and_none_defaults_to_half(self):
        items = [
            _make_item("z-1", "ZERO_IMP", importance=0.0),
            _make_item("n-1", "NONE_IMP", importance=None, timestamp="2026-10-01T00:00:00"),
            _make_item("h-1", "HIGH_IMP", importance=0.95, timestamp="2026-10-02T00:00:00"),
        ]
        with patch.object(serendipity.urllib.request, "urlopen", return_value=_FakeResponse({"items": items})):
            results = serendipity.gather_mnemosyne_memories(self.profile_home, limit=10)
        self.assertEqual([r["signal_key"] for r in results], ["mnemosyne:h-1", "mnemosyne:n-1"])
        self.assertEqual(results[1]["importance"], 0.5)

    def test_api_first_does_not_hit_sqlite_when_api_returns_empty(self):
        db = sqlite3.connect(self._db_path())
        db.execute(
            "CREATE TABLE episodic_memory (id TEXT, content TEXT, source TEXT, timestamp TEXT, importance REAL, session_id TEXT, scope TEXT)"
        )
        db.execute(
            "INSERT INTO episodic_memory VALUES (?, ?, ?, ?, ?, ?, ?)",
            ("db-1", "DB_ONLY_MEMORY sufficiently long text", "conv", "2026-10-01T00:00:00", 0.9, "hermes_agent:hawaii:local:dm:1", "session"),
        )
        db.commit()
        db.close()

        with patch.object(serendipity.urllib.request, "urlopen", return_value=_FakeResponse({"items": []})):
            results = serendipity.gather_mnemosyne_memories(self.profile_home, limit=5)
        self.assertEqual(results, [])

    def test_sqlite_fallback_keeps_global_scope_and_skips_crowding_and_checks_working_memory(self):
        db = sqlite3.connect(self._db_path())
        db.execute(
            "CREATE TABLE episodic_memory ("
            "id TEXT PRIMARY KEY, content TEXT, source TEXT, timestamp TEXT,"
            " importance REAL, session_id TEXT, scope TEXT, valid_until TEXT, superseded_by TEXT)"
        )
        db.execute(
            "CREATE TABLE working_memory ("
            "id TEXT PRIMARY KEY, content TEXT, source TEXT, timestamp TEXT,"
            " importance REAL, session_id TEXT, scope TEXT, valid_until TEXT, superseded_by TEXT)"
        )
        # Crowd episodic_memory with 80 other-profile rows, plus expired/superseded/fresh/low/silent rows.
        for i in range(80):
            db.execute(
                "INSERT INTO episodic_memory VALUES (?, ?, 'conv', '2026-10-01T00:00:00', 0.99, 'hermes_agent:daily:local:dm:1', 'session', NULL, NULL)",
                (f"ep-daily-{i}", f"DAILY_EPISODIC_{i} sufficiently long synthetic content"),
            )
        db.execute(
            "INSERT INTO episodic_memory VALUES ('ep-exp', 'EXPIRED_HAWAII sufficiently long synthetic content', 'conv', '2026-10-01T00:00:00', 0.99, 'hermes_agent:hawaii:local:dm:1', 'session', '2020-01-01T00:00:00', NULL)"
        )
        db.execute(
            "INSERT INTO episodic_memory VALUES ('ep-sup', 'SUPERSEDED_HAWAII sufficiently long synthetic content', 'conv', '2026-10-01T00:00:00', 0.99, 'hermes_agent:hawaii:local:dm:1', 'session', NULL, 'ep-new')"
        )
        db.execute(
            "INSERT INTO episodic_memory VALUES ('ep-zero', 'ZERO_IMP_HAWAII sufficiently long synthetic content', 'conv', '2026-10-01T00:00:00', 0.0, 'hermes_agent:hawaii:local:dm:1', 'session', NULL, NULL)"
        )
        db.execute(
            "INSERT INTO episodic_memory VALUES ('ep-silent', '[SILENT] HAWAII sufficiently long synthetic content', 'conv', '2026-10-01T00:00:00', 0.95, 'hermes_agent:hawaii:local:dm:1', 'session', NULL, NULL)"
        )
        # Put a global memory (origin=daily, scope=global) in episodic_memory
        db.execute(
            "INSERT INTO episodic_memory VALUES ('ep-global', 'GLOBAL_EPISODIC sufficiently long synthetic content', 'conv', '2026-10-05T00:00:00', 0.85, 'hermes_agent:daily:local:dm:2', 'global', NULL, NULL)"
        )
        # Put eligible memories in working_memory (including higher importance and duplicate id check)
        db.execute(
            "INSERT INTO working_memory VALUES ('wm-hawaii', 'WORKING_HAWAII sufficiently long synthetic content', 'conv', '2026-10-06T00:00:00', 0.92, 'agent:HAWAII:local:dm:3', 'session', NULL, NULL)"
        )
        db.execute(
            "INSERT INTO working_memory VALUES ('ep-global', 'GLOBAL_EPISODIC sufficiently long synthetic content', 'conv', '2026-10-05T00:00:00', 0.85, 'hermes_agent:daily:local:dm:2', 'global', NULL, NULL)"
        )
        db.execute(
            "INSERT INTO working_memory VALUES ('wm-unknown', 'WORKING_UNKNOWN sufficiently long synthetic content', 'conv', '2026-10-04T00:00:00', 0.75, 'hermes_20261004_120000_abc', 'session', NULL, NULL)"
        )
        db.commit()
        db.close()

        with patch.object(serendipity.urllib.request, "urlopen", side_effect=urllib.error.URLError("down")):
            results = serendipity.gather_mnemosyne_memories(self.profile_home, limit=10)

        keys = [r["signal_key"] for r in results]
        self.assertEqual(keys, ["mnemosyne:wm-hawaii", "mnemosyne:ep-global", "mnemosyne:wm-unknown"])

    def test_sqlite_uses_working_memory_when_episodic_has_only_ineligible_rows(self):
        db = sqlite3.connect(self._db_path())
        db.execute(
            "CREATE TABLE episodic_memory (id TEXT, content TEXT, source TEXT, timestamp TEXT, importance REAL, session_id TEXT, scope TEXT)"
        )
        db.execute(
            "CREATE TABLE working_memory (id TEXT, content TEXT, source TEXT, timestamp TEXT, importance REAL, session_id TEXT, scope TEXT)"
        )
        db.execute(
            "INSERT INTO episodic_memory VALUES ('ep-other', 'DAILY_ONLY sufficiently long synthetic content', 'conv', '2026-10-01T00:00:00', 0.99, 'hermes_agent:daily:local:dm:1', 'session')"
        )
        db.execute(
            "INSERT INTO working_memory VALUES ('wm-ok', 'WORKING_ELIGIBLE sufficiently long synthetic content', 'conv', '2026-10-01T00:00:00', 0.7, 'hermes_agent:hawaii:local:dm:1', 'session')"
        )
        db.commit()
        db.close()

        with patch.object(serendipity.urllib.request, "urlopen", side_effect=OSError("refused")):
            results = serendipity.gather_mnemosyne_memories(self.profile_home, limit=5)

        self.assertEqual([r["signal_key"] for r in results], ["mnemosyne:wm-ok"])

    def test_sqlite_older_schema_without_scope_or_lifecycle_columns(self):
        db = sqlite3.connect(self._db_path())
        # Pre-v2.2 schema: no scope, valid_until, superseded_by, created_at; no working_memory table
        db.execute(
            "CREATE TABLE episodic_memory (id TEXT, content TEXT, source TEXT, timestamp TEXT, importance REAL, session_id TEXT)"
        )
        db.execute(
            "INSERT INTO episodic_memory VALUES ('leg-other', 'OTHER_PROFILE sufficiently long synthetic content', 'conv', '2026-10-01T00:00:00', 0.9, 'hermes_agent:daily:local:dm:1')"
        )
        db.execute(
            "INSERT INTO episodic_memory VALUES ('leg-own', 'OWN_PROFILE sufficiently long synthetic content', 'conv', '2026-10-01T00:00:00', 0.8, 'hermes_agent:hawaii')"
        )
        db.execute(
            "INSERT INTO episodic_memory VALUES ('leg-unk', 'UNKNOWN_LEGACY sufficiently long synthetic content', 'conv', '2026-10-02T00:00:00', 0.7, 'legacy_id_without_prefix')"
        )
        db.commit()
        db.close()

        with patch.object(serendipity.urllib.request, "urlopen", side_effect=OSError("refused")):
            results = serendipity.gather_mnemosyne_memories(self.profile_home, limit=5)

        self.assertEqual([r["signal_key"] for r in results], ["mnemosyne:leg-own", "mnemosyne:leg-unk"])

    def test_sqlite_profile_wildcard_and_prefix_isolation_and_root_home(self):
        # Profile name containing '_' must not behave as SQL LIKE single-char wildcard.
        work_main = self.tmp / "profiles" / "work_main"
        work_main.mkdir(parents=True)

        db = sqlite3.connect(self._db_path())
        db.execute(
            "CREATE TABLE working_memory (id TEXT, content TEXT, source TEXT, timestamp TEXT, importance REAL, session_id TEXT, scope TEXT)"
        )
        rows = [
            ("m-wild", "WILD_OTHER sufficiently long synthetic content", "hermes_agent:workXmain:local:dm:1", "session", 0.9),
            ("m-pref", "PREFIX_OTHER sufficiently long synthetic content", "hermes_agent:work_main_2:local:dm:1", "session", 0.9),
            ("m-own", "OWN_WORK_MAIN sufficiently long synthetic content", "hermes_agent:work_main:local:dm:1", "session", 0.8),
            ("m-glob", "GLOBAL_SHARED sufficiently long synthetic content", "hermes_agent:daily:local:dm:1", "global", 0.7),
            ("m-unk", "UNKNOWN_EMPTY_SEG sufficiently long synthetic content", "agent::local:dm:1", "session", 0.6),
        ]
        for mid, content, sid, scope, imp in rows:
            db.execute(
                "INSERT INTO working_memory VALUES (?, ?, 'conv', '2026-10-01T00:00:00', ?, ?, ?)",
                (mid, content, imp, sid, scope),
            )
        db.commit()
        db.close()

        with patch.object(serendipity.urllib.request, "urlopen", side_effect=OSError("refused")):
            work_res = serendipity.gather_mnemosyne_memories(work_main, limit=10)
            root_res = serendipity.gather_mnemosyne_memories(self.tmp, limit=10)

        self.assertEqual(
            [r["signal_key"] for r in work_res],
            ["mnemosyne:m-own", "mnemosyne:m-glob", "mnemosyne:m-unk"],
        )
        # Unprofiled root home keeps only global + unknown-origin
        self.assertEqual(
            [r["signal_key"] for r in root_res],
            ["mnemosyne:m-glob", "mnemosyne:m-unk"],
        )


if __name__ == "__main__":
    unittest.main()

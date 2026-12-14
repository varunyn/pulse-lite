"""Memory-store selection (`memory_source`) and the native and Hindsight readers."""
from __future__ import annotations

import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from core import config, signals


class _Resp:
    def __init__(self, payload):
        self.payload = json.dumps(payload).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def read(self):
        return self.payload


class MemorySourceTest(unittest.TestCase):
    def setUp(self):
        self.home = Path(tempfile.mkdtemp(prefix="pulse-lite-mem-"))
        self.addCleanup(shutil.rmtree, self.home, ignore_errors=True)

    def provider(self, name):
        (self.home / "config.yaml").write_text(f"memory:\n  provider: {name}\n", encoding="utf-8")

    def test_auto_follows_the_profile_memory_provider(self):
        self.assertEqual(signals.memory_backend(self.home), "native")
        for name, backend in (("hindsight", "hindsight"), ("Mnemosyne", "mnemosyne"),
                              ("honcho", "native")):
            self.provider(name)
            self.assertEqual(signals.memory_backend(self.home), backend)
        self.assertEqual(signals.memory_backend(self.home, "none"), "none")
        self.assertEqual(signals.memory_backend(self.home, "native"), "native")

    def test_setting_accepts_only_known_sources(self):
        class Ctx:
            def __init__(self, value):
                self.value = value

            def get_config(self, name, default):
                return self.value if name == "memory_source" else default

        self.assertEqual(config.Settings.load(Ctx(" Hindsight ")).memory_source, "hindsight")
        self.assertEqual(config.Settings.load(Ctx("bogus")).memory_source, "auto")

    def test_an_external_store_is_read_with_the_native_files(self):
        self.provider("hindsight")
        with patch.object(signals, "gather_hindsight_memories", return_value=[{"x": 1}]) as hs, \
                patch.object(signals, "gather_mnemosyne_memories") as mn, \
                patch.object(signals, "gather_native_memories", return_value=[{"n": 1}]) as nat:
            self.assertEqual(signals.gather_memories(self.home, limit=6), [{"n": 1}, {"x": 1}])
            self.assertEqual(signals.gather_memories(self.home, source="none"), [])
        nat.assert_called_once_with(self.home, limit=3)
        hs.assert_called_once_with(self.home, limit=5)  # native left room for more
        mn.assert_not_called()

    def test_native_source_reads_only_the_native_files(self):
        with patch.object(signals, "gather_hindsight_memories") as hs, \
                patch.object(signals, "gather_native_memories", return_value=[{"n": 1}]) as nat:
            self.assertEqual(signals.gather_memories(self.home, source="native", limit=4), [{"n": 1}])
        nat.assert_called_once_with(self.home, limit=4)
        hs.assert_not_called()

    def test_native_reads_user_then_memory_entries(self):
        mem = self.home / "memories"
        mem.mkdir()
        (mem / "USER.md").write_text("Prefers morning runs before work.\n§\nshort\n", encoding="utf-8")
        (mem / "MEMORY.md").write_text(
            "Project notes live in the Obsidian vault.\n§\nPrefers morning runs before work.\n"
            "§\n[cronjob] pulse-lite digest entry text\n", encoding="utf-8")
        found = signals.gather_native_memories(self.home)
        self.assertEqual([m["text"] for m in found],
                         ["Prefers morning runs before work.",
                          "Project notes live in the Obsidian vault."])
        self.assertEqual(found[0]["date"], "")
        self.assertTrue(found[0]["signal_key"].startswith("native:"))

    def test_hindsight_connection_mirrors_the_plugin(self):
        hs = self.home / "hindsight"
        hs.mkdir()
        (hs / "config.json").write_text(json.dumps(
            {"mode": "local_external", "api_url": "http://hindsight:8888/", "bank_id": "daily"}))
        self.assertEqual(signals.hindsight_connection(self.home),
                         ("http://hindsight:8888", "daily", ""))
        (self.home / ".env").write_text("HINDSIGHT_BANK_ID=override\nHINDSIGHT_API_KEY=k\n")
        self.assertEqual(signals.hindsight_connection(self.home),
                         ("http://hindsight:8888", "override", "k"))
        for cfg in ({"mode": "local_embedded"}, {"mode": "local"},
                    {"mode": "local_external", "bank_id_template": "hermes-{profile}"},
                    {"mode": "local_external", "chats": {"x": {"bank_id": "b"}}},
                    {"mode": "local_external", "recall_additional_banks": ["shared"]}):
            with self.subTest(cfg=cfg):
                (hs / "config.json").write_text(json.dumps(cfg))
                self.assertIsNone(signals.hindsight_connection(self.home))

    def test_hindsight_reads_observations_then_facts(self):
        hs = self.home / "hindsight"
        hs.mkdir()
        (hs / "config.json").write_text(json.dumps(
            {"mode": "local_external", "api_url": "http://hindsight:8888", "bank_id": "daily"}))

        def item(i, text, session_id=""):
            return {"id": f"id{i}", "text": text,
                    "mentioned_at": "2026-12-01T10:00:00+00:00",
                    "metadata": {"session_id": session_id} if session_id else {}}

        pages = {
            "observation": [item(1, "The user prefers warm, concise morning messages."),
                            item(2, "too short")],
            "world": [item(3, "Varun will have a rental car for the Kauai trip."),
                      item(4, "Morning digest generated for the user by cron.", "cron_job_1"),
                      item(5, "A fact that does not fit within the limit at all.")],
        }
        urls = []

        def urlopen(req, timeout):
            urls.append(req.full_url)
            fact_type = req.full_url.split("type=", 1)[1].split("&", 1)[0]
            return _Resp({"items": pages[fact_type]})

        with patch.object(signals.urllib.request, "urlopen", side_effect=urlopen):
            found = signals.gather_hindsight_memories(self.home, limit=2)
        self.assertTrue(urls[0].startswith(
            "http://hindsight:8888/v1/default/banks/daily/memories/list?type=observation&"))
        self.assertIn("time_field=mentioned_at", urls[0])
        self.assertIn("state=valid", urls[0])
        self.assertEqual([m["signal_key"] for m in found], ["hindsight:id1", "hindsight:id3"])
        self.assertEqual(found[0]["date"], "2026-12-01")

    def test_hindsight_unreachable_yields_nothing(self):
        (self.home / "hindsight").mkdir()
        (self.home / "hindsight" / "config.json").write_text(json.dumps({"mode": "local_external"}))
        with patch.object(signals.urllib.request, "urlopen", side_effect=OSError("down")):
            self.assertEqual(signals.gather_hindsight_memories(self.home), [])


if __name__ == "__main__":
    unittest.main()

"""Supporting context for the decision gate: memories from the profile's
memory store (Hermes native memory, Hindsight or Mnemosyne), the Vault, and
an optional deployment-local source.

Signals never become messages on their own. They reach the gate beside the
due moves, so a move can be sent with a concrete, timely connection.

Deployment-local signals
    A deployment may drop a `local_signals.py` next to the plugin's
    `__init__.py` defining `gather_signals(hermes_home: Path, limit: int)
    -> list[dict]` (each dict with a unique `signal_key`). Its signals are
    offered to the gate as supporting context, so host-specific sources
    never require patching this module. The file is not part of the repo.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import logging
import os
import re
import sqlite3
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from . import clock, paths

logger = logging.getLogger(__name__)

Ranked = Tuple[Tuple[float, str], Dict[str, Any]]  # ((importance, sort_ts), signal)


# ── memory store ──────────────────────────────────────────────────────────────

# `memory_source` choices. `auto` reads the store the profile's own
# `memory.provider` writes to; any other provider (or none) leaves Hermes'
# native MEMORY.md/USER.md as the profile's memory. Hermes keeps the native
# files next to an external provider, so an external store is read together
# with them.
MEMORY_SOURCES = ("auto", "native", "hindsight", "mnemosyne", "none")


def memory_backend(hermes_home: Path, source: str = "auto") -> str:
    """The store `source` names, resolving `auto` from the profile config."""
    if source != "auto":
        return source
    provider = str(paths.section(paths.read_config(hermes_home), "memory").get("provider") or "")
    provider = provider.strip().lower()
    return provider if provider in ("hindsight", "mnemosyne") else "native"


def gather_memories(hermes_home: Path, *, source: str = "auto",
                    limit: int = 6) -> List[Dict[str, Any]]:
    """Up to *limit* dormant memories, best first: from the native files, and
    with an external store (Hindsight, Mnemosyne) half of them from the
    native files and the rest from that store. Each carries `signal_key`,
    `source`, `date` (may be empty) and `text`."""
    backend = memory_backend(hermes_home, source)
    if limit <= 0 or backend == "none":
        return []
    if backend == "native":
        return gather_native_memories(hermes_home, limit=limit)
    external = {"hindsight": gather_hindsight_memories,
                "mnemosyne": gather_mnemosyne_memories}[backend]
    native = gather_native_memories(hermes_home, limit=limit // 2)
    return native + external(hermes_home, limit=limit - len(native))


def _usable_memory(content: str, session_id: Any = None) -> bool:
    return (len(content) >= 25 and "[SILENT]" not in content
            and not _from_automation(session_id, content))


# ── native (MEMORY.md / USER.md) ──────────────────────────────────────────────

NATIVE_ENTRY_DELIMITER = "\n§\n"  # Hermes tools/memory_tool_store.ENTRY_DELIMITER
_NATIVE_FILES = ("USER.md", "MEMORY.md")  # facts about the user first


def gather_native_memories(hermes_home: Path, *, limit: int = 12) -> List[Dict[str, Any]]:
    """Entries of the profile's built-in memory files, USER.md first. They
    carry no dates, so file order is the ranking."""
    found: List[Dict[str, Any]] = []
    seen: set = set()
    for name in _NATIVE_FILES:
        try:
            raw = (hermes_home / "memories" / name).read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        for entry in raw.split(NATIVE_ENTRY_DELIMITER):
            content = re.sub(r"\s+", " ", entry).strip()
            key = _stable_key(content)
            if key in seen or not _usable_memory(content):
                continue
            seen.add(key)
            found.append({"signal_key": f"native:{key}", "source": "native",
                          "date": "", "text": content[:320]})
            if len(found) >= limit:
                return found
    return found


# ── Hindsight ─────────────────────────────────────────────────────────────────

HINDSIGHT_PAGE_SIZE = 200
HINDSIGHT_CLOUD_URL = "https://api.hindsight.vectorize.io"
HINDSIGHT_LOCAL_URL = "http://localhost:8888"
# Observations (Hindsight's consolidated, deduplicated beliefs) first, then
# raw facts about the world and the user to fill the remaining slots;
# `experience` facts are the agent's own actions, never a user signal.
_HINDSIGHT_FACT_TYPES = ("observation", "world")
_HINDSIGHT_EMBEDDED_MODES = ("local", "local_embedded")  # "local" is the plugin's legacy name
# Settings that route a chat to a bank other than the static one.
_HINDSIGHT_ROUTED_BANKS = ("bank_id_template", "chats", "recall_additional_banks",
                           "recallAdditionalBanks")

def hindsight_connection(hermes_home: Path) -> Optional[Tuple[str, str, str]]:
    """(api_url, bank_id, api_key) of the profile's static Hindsight bank,
    resolved as the Hindsight plugin does: `<home>/hindsight/config.json`,
    then `HINDSIGHT_*` from the profile `.env` and the environment.

    None whenever the plugin's own resolution could pick another bank or
    address than this one: embedded modes (only the plugin knows the
    daemon), a bank template, per-chat banks or extra recall banks."""
    try:
        cfg = json.loads((hermes_home / "hindsight" / "config.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        cfg = {}
    if not isinstance(cfg, dict):
        cfg = {}
    env = paths.dotenv(hermes_home / ".env")

    def setting(name: str) -> str:
        return str(env.get(name) or os.environ.get(name) or "").strip()

    mode = str(cfg.get("mode") or setting("HINDSIGHT_MODE") or "cloud").strip()
    if mode in _HINDSIGHT_EMBEDDED_MODES or any(cfg.get(k) for k in _HINDSIGHT_ROUTED_BANKS):
        return None
    banks = paths.section(cfg, "banks", "hermes")
    url = str(cfg.get("api_url") or setting("HINDSIGHT_API_URL")
              or (HINDSIGHT_LOCAL_URL if mode == "local_external" else HINDSIGHT_CLOUD_URL))
    bank = setting("HINDSIGHT_BANK_ID") or str(cfg.get("bank_id") or banks.get("bankId") or "hermes")
    key = str(cfg.get("apiKey") or cfg.get("api_key") or setting("HINDSIGHT_API_KEY"))
    return url.rstrip("/"), bank, key


def _hindsight_page(url: str, bank: str, key: str, fact_type: str,
                    cutoff: str) -> List[Dict[str, Any]]:
    """The newest valid memories of one fact type last mentioned before *cutoff*."""
    query = urllib.parse.urlencode({
        "type": fact_type, "limit": HINDSIGHT_PAGE_SIZE, "state": "valid",
        "time_field": "mentioned_at", "end_date": cutoff,
    })
    req = urllib.request.Request(
        f"{url}/v1/default/banks/{urllib.parse.quote(bank, safe='')}/memories/list?{query}",
        headers={"Authorization": f"Bearer {key}"} if key else {}, method="GET")
    with urllib.request.urlopen(req, timeout=3.0) as resp:
        payload = json.loads(resp.read().decode("utf-8", errors="replace"))
    items = payload.get("items") if isinstance(payload, dict) else None
    return [item for item in items if isinstance(item, dict)] if isinstance(items, list) else []


def gather_hindsight_memories(hermes_home: Path, *, limit: int = 12,
                              min_age_days: float = 3.0) -> List[Dict[str, Any]]:
    """The newest valid observations, then facts, last mentioned at least
    *min_age_days* ago. A bank belongs to one profile, so no origin filter."""
    connection = hindsight_connection(hermes_home)
    if connection is None:
        return []
    cutoff = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - min_age_days * 86400))
    found: List[Dict[str, Any]] = []
    for fact_type in _HINDSIGHT_FACT_TYPES:
        try:
            page = _hindsight_page(*connection, fact_type, cutoff)
        except Exception:  # noqa: BLE001 - an unreachable store only drops supporting context
            logger.debug("pulse-lite: Hindsight memories unavailable", exc_info=True)
            return found
        for item in page:
            content = str(item.get("text") or "").strip()
            metadata = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
            if not item.get("id") or not _usable_memory(content, metadata.get("session_id")):
                continue
            found.append({"signal_key": f"hindsight:{item['id']}", "source": "hindsight",
                          "date": str(item.get("mentioned_at") or "")[:10], "text": content[:320]})
            if len(found) >= limit:
                return found
    return found


# ── Mnemosyne ─────────────────────────────────────────────────────────────────

MNEMOSYNE_API_PAGE_SIZE = 200
MNEMOSYNE_API_MAX_PAGES = 10
_MNEMOSYNE_TABLES = ("episodic_memory", "working_memory")


def _mnemosyne_db_path(hermes_home: Path) -> Optional[Path]:
    for candidate in (
        paths.deployment_root(hermes_home) / "mnemosyne" / "data" / "mnemosyne.db",
        hermes_home / "mnemosyne" / "data" / "mnemosyne.db",
    ):
        if candidate.exists():
            return candidate
    return None


def memory_origin_profile(session_id: Any) -> Optional[str]:
    """Profile segment of a Mnemosyne session_id, or None when it carries none.

    Session ids look like `hermes_agent:<profile>:local:dm:...` (API) or
    `agent:<profile>:...`; older or consolidated rows may have no profile.
    """
    parts = str(session_id or "").split(":")
    if len(parts) >= 2 and parts[0] in ("hermes_agent", "agent") and parts[1]:
        return parts[1].lower()
    return None


def _memory_in_profile(session_id: Any, scope: Any, profile: str) -> bool:
    return (str(scope or "").strip().lower() == "global"
            or memory_origin_profile(session_id) in (None, profile))


def _from_automation(session_id: Any, content: str) -> bool:
    """A memory written from a cron run or from pulse-lite's own output.
    Feeding these back would make pulse-lite quote itself."""
    sid = str(session_id or "").lower()
    if re.search(r"(^|[:_])cron([:_]|$)", sid):
        return True
    lowered = content.lower()
    return "[cronjob" in lowered or "pulse-lite" in lowered or "pulselite" in lowered


def _stable_key(*parts: Any) -> str:
    """A process-independent digest (Python's hash() is salted per process,
    so it can never key a cooldown that must survive restarts)."""
    return hashlib.sha1("\x1f".join(str(p) for p in parts).encode("utf-8")).hexdigest()[:16]


def _normalize_memory(item: Dict[str, Any], *, profile: str, cutoff_iso: str,
                      now_iso: str) -> Optional[Ranked]:
    """The ranked candidate for an eligible memory, else None."""
    if str(item.get("status") or "").strip().lower() in ("expired", "superseded"):
        return None
    if str(item.get("superseded_by") or "").strip():
        return None
    valid_until = str(item.get("valid_until") or "").strip()
    if valid_until and valid_until <= now_iso:
        return None
    # Mnemosyne is one store shared by every profile; a memory's origin
    # profile is stamped in its session_id. Keep only this profile's (plus
    # global and unknown-origin) memories.
    if not _memory_in_profile(item.get("session_id"), item.get("scope"), profile):
        return None
    content = str(item.get("content") or "").strip()
    if not _usable_memory(content, item.get("session_id")):
        return None
    ts = str(item.get("timestamp") or "")
    if ts and ts[:10] > cutoff_iso:
        return None  # too fresh; save it for serendipity later
    raw_importance = item.get("importance")
    try:
        importance = 0.5 if raw_importance in (None, "") else float(raw_importance)
    except (TypeError, ValueError):
        return None
    if not importance >= 0.5:
        return None
    memory_id = item.get("id")
    key = memory_id if memory_id not in (None, "") else _stable_key(content)
    return (importance, ts or str(item.get("created_at") or "")), {
        "signal_key": f"mnemosyne:{key}",
        "source": "mnemosyne",
        "date": ts[:10] if ts else "",
        "text": content[:320],
        "importance": importance,
    }


def _fetch_mnemosyne_api(url: str, *, limit: int, profile: str, cutoff_iso: str,
                         now_iso: str) -> Tuple[bool, List[Ranked]]:
    """(complete, eligible): complete=False lets the caller fall back to SQLite."""
    eligible: List[Ranked] = []
    seen_raw: set = set()
    eligible_keys: set = set()
    offset = 0
    for _ in range(MNEMOSYNE_API_MAX_PAGES):
        req = urllib.request.Request(
            f"{url}/api/memories?limit={MNEMOSYNE_API_PAGE_SIZE}&offset={offset}"
            "&sort=importance&kind=all&status=active",
            method="GET",
        )
        try:
            with urllib.request.urlopen(req, timeout=2.0) as resp:
                payload = json.loads(resp.read().decode("utf-8", errors="replace"))
        except Exception:  # noqa: BLE001 - incomplete; caller falls back to SQLite
            break
        page = payload.get("items") if isinstance(payload, dict) else None
        if not isinstance(page, list):
            break
        if not page:
            return True, eligible
        new_in_page = 0
        for item in page:
            if not isinstance(item, dict):
                continue
            item_id = item.get("id")
            raw_key = (("id", str(item_id)) if item_id not in (None, "") else
                       ("body", str(item.get("session_id") or ""),
                        str(item.get("timestamp") or ""), str(item.get("content") or "")))
            if raw_key in seen_raw:
                continue
            seen_raw.add(raw_key)
            new_in_page += 1
            ranked = _normalize_memory(item, profile=profile, cutoff_iso=cutoff_iso, now_iso=now_iso)
            if ranked is not None:
                eligible.append(ranked)
                eligible_keys.add(ranked[1]["signal_key"])
        if len(eligible_keys) >= limit or len(page) < MNEMOSYNE_API_PAGE_SIZE:
            return True, eligible
        if new_in_page == 0:
            break
        offset += len(page)
    return False, eligible


def _fetch_mnemosyne_sqlite(db_path: Path, *, limit: int, profile: str, cutoff_iso: str,
                            now_iso: str) -> List[Ranked]:
    """Read-only fallback across the episodic and working memory tables."""
    eligible: List[Ranked] = []
    try:
        db = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=3)
    except Exception:  # noqa: BLE001
        return eligible
    try:
        db.row_factory = sqlite3.Row
        db.create_function("pulse_in_profile", 2,
                           lambda session_id, scope: _memory_in_profile(session_id, scope, profile))
        names = ("id", "content", "timestamp", "importance", "session_id", "scope",
                 "created_at", "valid_until", "superseded_by")
        for table in _MNEMOSYNE_TABLES:
            cols = {r[1] for r in db.execute(f"PRAGMA table_info({table})")}
            if "content" not in cols:
                continue
            columns = ", ".join(n if n in cols else f"NULL AS {n}" for n in names)
            rows = db.execute(
                f"SELECT * FROM (SELECT {columns} FROM {table})"
                " WHERE length(content) >= 25 AND pulse_in_profile(session_id, scope)"
                " ORDER BY CAST(COALESCE(NULLIF(importance, ''), 0.5) AS REAL) DESC,"
                " COALESCE(NULLIF(timestamp, ''), created_at, '') DESC, id"
            )
            table_keys: set = set()
            for row in rows:
                ranked = _normalize_memory(dict(row), profile=profile,
                                           cutoff_iso=cutoff_iso, now_iso=now_iso)
                if ranked is None or ranked[1]["signal_key"] in table_keys:
                    continue
                table_keys.add(ranked[1]["signal_key"])
                eligible.append(ranked)
                if len(table_keys) >= limit:
                    break
    except Exception:  # noqa: BLE001
        return eligible
    finally:
        db.close()
    return eligible


def gather_mnemosyne_memories(hermes_home: Path, *, limit: int = 12,
                              min_age_days: float = 3.0) -> List[Dict[str, Any]]:
    """Older, important memories for this profile (API first, SQLite fallback)."""
    if limit <= 0:
        return []
    now = time.time()
    window = {
        "profile": paths.profile_name(hermes_home),
        "cutoff_iso": time.strftime("%Y-%m-%d", time.gmtime(now - min_age_days * 86400)),
        "now_iso": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now)),
    }
    url = os.environ.get("MNEMOSYNE_URL", "http://127.0.0.1:8765").rstrip("/")
    complete, eligible = _fetch_mnemosyne_api(url, limit=limit, **window)
    if not complete:
        db_path = _mnemosyne_db_path(hermes_home)
        if db_path is not None:
            eligible.extend(_fetch_mnemosyne_sqlite(db_path, limit=limit, **window))
    best: Dict[str, Ranked] = {}
    for sort_key, signal in eligible:
        previous = best.get(signal["signal_key"])
        if previous is None or sort_key > previous[0]:
            best[signal["signal_key"]] = (sort_key, signal)
    ranked = sorted(best.values(), key=lambda pair: pair[0], reverse=True)
    return [signal for _, signal in ranked[:limit]]


# ── Vault ─────────────────────────────────────────────────────────────────────

def vault_root(hermes_home: Path, *, vault_path: Optional[str] = None) -> Optional[Path]:
    """The configured vault directory, else HERMES_VAULT_DIR, /vault, or a
    `Hermes-Vault` next to the deployment."""
    if vault_path is not None and vault_path.strip():
        explicit = Path(vault_path.strip()).expanduser()
        return explicit if explicit.is_dir() else None
    for path in (
        Path(os.environ.get("HERMES_VAULT_DIR") or "/vault"),
        hermes_home.parent.parent / "Hermes-Vault",
        hermes_home.parent.parent.parent / "Hermes-Vault",
    ):
        if path.is_dir():
            return path
    return None


def _all_notes(vault: Path) -> set[Path]:
    notes: set[Path] = set()
    for dirpath, dirnames, filenames in os.walk(vault):
        dirnames[:] = sorted(d for d in dirnames
                             if not d.startswith(".") and not (Path(dirpath) / d).is_symlink())
        for name in filenames:
            if name.startswith(".") or not name.lower().endswith(".md"):
                continue
            path = Path(dirpath) / name
            try:
                if path.resolve() == path:
                    notes.add(path)
            except (OSError, RuntimeError):
                continue
    return notes


def _scoped_notes(vault: Path, include_paths: List[str]) -> Optional[set[Path]]:
    """Notes under the relative allowlist; None for a malformed scope."""
    notes: set[Path] = set()
    for raw_path in include_paths:
        candidate = Path(raw_path)
        if not candidate.parts or candidate.is_absolute() or ".." in candidate.parts:
            return None  # a malformed explicit scope must never widen access
        target = vault / candidate
        try:
            if target.resolve() != target:
                continue
            for path in target.rglob("*.md") if target.is_dir() else (target,):
                if path.suffix.lower() == ".md" and path.resolve() == path:
                    notes.add(path)
        except (OSError, RuntimeError):
            continue
    return notes


def gather_vault_signals(hermes_home: Path, *, limit: int = 10, vault_path: Optional[str] = None,
                         include_paths: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    """The most recently modified vault notes.

    `include_paths=None` scans every non-hidden Markdown note; `[]` disables
    Vault signals; otherwise only the listed relative files and folders count.
    """
    vault = vault_root(hermes_home, vault_path=vault_path)
    if vault is None or include_paths == []:
        return []
    vault = vault.resolve()
    notes = _all_notes(vault) if include_paths is None else _scoped_notes(vault, include_paths)
    if not notes:
        return []
    files: List[Tuple[float, Path]] = []
    for path in sorted(notes):
        try:
            if path.is_file():
                files.append((path.stat().st_mtime, path))
        except OSError:
            continue
    files.sort(key=lambda pair: pair[0], reverse=True)
    signals: List[Dict[str, Any]] = []
    for mtime, path in files[:limit]:
        try:
            raw = path.read_text(encoding="utf-8", errors="replace")[:1200]
        except OSError:
            continue
        body = re.sub(r"^---\n.*?\n---\n", "", raw, count=1, flags=re.DOTALL).strip()
        snippet = re.sub(r"\s+", " ", body)[:280]
        if not snippet:
            continue
        relative = path.relative_to(vault)
        key_path = relative if len(relative.parts) > 1 else Path(vault.name) / relative
        signals.append({
            "signal_key": f"vault:{key_path}",
            "title": path.stem,
            "folder": path.parent.name,
            "date": clock.day_key(clock.from_ts(mtime)),
            "snippet": snippet,
        })
    return signals


# ── deployment-local source ───────────────────────────────────────────────────

LOCAL_SIGNALS_FILE = paths.PLUGIN_DIR / "local_signals.py"
_LOCAL_LOCK = threading.Lock()
_local_module: Any = None


def _load_local_module() -> Any:
    global _local_module
    with _LOCAL_LOCK:
        if _local_module is None:
            spec = importlib.util.spec_from_file_location(
                f"{__name__}._local_signals", LOCAL_SIGNALS_FILE)
            if spec is None or spec.loader is None:
                raise ImportError(f"cannot load {LOCAL_SIGNALS_FILE}")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            _local_module = module
        return _local_module


def gather_local_signals(hermes_home: Path, *, limit: int = 4) -> List[Dict[str, Any]]:
    """Signals from the deployment's optional `local_signals.py` (see module doc)."""
    if limit <= 0 or not LOCAL_SIGNALS_FILE.is_file():
        return []
    try:
        found = _load_local_module().gather_signals(hermes_home, limit)
    except Exception:  # noqa: BLE001 - a broken local source never blocks the gate
        logger.exception("pulse-lite: local_signals.gather_signals failed")
        return []
    if not isinstance(found, list):
        return []
    return [s for s in found
            if isinstance(s, dict) and isinstance(s.get("signal_key"), str) and s["signal_key"]][:limit]

"""Serendipity signal sources: Mnemosyne memories, past chats, the Vault, and
an optional deployment-local source.

Every source returns dicts carrying a stable `signal_key`. A signal used in
a sent nudge is recorded in `signals_seen` and skipped for
`SIGNAL_COOLDOWN_DAYS`.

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
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from . import clock, hermes_state, paths

logger = logging.getLogger(__name__)

SIGNAL_COOLDOWN_DAYS = 21

Ranked = Tuple[Tuple[float, str], Dict[str, Any]]  # ((importance, sort_ts), signal)


# ── cooldown ──────────────────────────────────────────────────────────────────

def seen_keys(conn: sqlite3.Connection, now: float) -> set[str]:
    rows = conn.execute(
        "SELECT signal_key FROM signals_seen WHERE seen_at >= ?",
        (now - SIGNAL_COOLDOWN_DAYS * 86400,),
    ).fetchall()
    return {str(r[0]) for r in rows}


def mark_seen(conn: sqlite3.Connection, signal_key: str) -> None:
    if signal_key:
        conn.execute(
            "INSERT OR REPLACE INTO signals_seen(signal_key, seen_at) VALUES(?, ?)",
            (signal_key, time.time()),
        )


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
    if len(content) < 25 or "[SILENT]" in content:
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


# ── past chats ────────────────────────────────────────────────────────────────

def gather_past_session_topics(hermes_home: Path, *, limit: int = 8, min_age_days: float = 5.0,
                               max_age_days: float = 60.0) -> List[Dict[str, Any]]:
    """Titles of older non-cron sessions, for dormant-thread recall."""
    now = time.time()
    rows = hermes_state.session_titles(
        hermes_home, oldest=now - max_age_days * 86400,
        newest=now - min_age_days * 86400, limit=limit * 2,
    )
    results: List[Dict[str, Any]] = []
    for sid, title, started_at, source in rows:
        clean = str(title or "").strip()
        if len(clean) < 8:
            continue
        results.append({
            "signal_key": f"session:{sid}",
            "source": f"past_chat ({source})",
            "date": clock.day_key(clock.from_ts(float(started_at or 0))),
            "text": clean[:180],
        })
        if len(results) >= limit:
            break
    return results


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

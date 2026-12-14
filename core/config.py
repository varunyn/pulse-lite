"""Plugin settings: the single parser of `plugins.entries.pulse-lite.settings`.

Every option in plugin.yaml's `config_schema` is a field here, with the same
default. Values come from the host context (`ctx.get_config`); without a
context (tests, dry runs outside Hermes) the defaults apply.
"""
from __future__ import annotations

from dataclasses import dataclass, fields
from typing import Any, Callable, Dict, Optional, Tuple

from . import pacing, signals

_TRUE = (True, "true", "on", "yes", 1)
_FALSE = (False, "false", "off", "no", 0)


def _bool(value: Any, default: bool) -> bool:
    if isinstance(value, str):
        value = value.strip().lower()
    if value in _TRUE:
        return True
    if value in _FALSE:
        return False
    return default


def _int(low: int, high: int) -> Callable[[Any, int], int]:
    def parse(value: Any, default: int) -> int:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            return default
        return max(low, min(high, parsed))
    return parse


def _choice(options: Tuple[str, ...]) -> Callable[[Any, str], str]:
    def parse(value: Any, default: str) -> str:
        value = value.strip().lower() if isinstance(value, str) else value
        return value if value in options else default
    return parse


def _optional_str(value: Any, default: Optional[str]) -> Optional[str]:
    return value.strip() if isinstance(value, str) and value.strip() else default


def _path_list(value: Any, default: Optional[Tuple[str, ...]]) -> Optional[Tuple[str, ...]]:
    """None scans the whole vault; a malformed list fails closed to ()."""
    if value is None:
        return None
    if not isinstance(value, (list, tuple)) or any(
        not isinstance(item, str) or not item.strip() for item in value
    ):
        return ()
    return tuple(item.strip() for item in value)


@dataclass(frozen=True)
class Settings:
    enabled: bool = True
    transcript_chars: int = 24000
    min_score: int = 7
    jev_gate_enabled: bool = False
    max_nudges_per_day: int = pacing.MAX_NUDGES_PER_DAY
    allow_bot_chat_fallback: bool = True
    allow_push_fallback: bool = True
    serendipity_enabled: bool = True
    memory_source: str = "auto"
    vault_path: Optional[str] = None
    vault_include_paths: Optional[Tuple[str, ...]] = None
    spontaneous_jitter: bool = True
    scheduler_enabled: bool = True
    scheduler_interval_minutes: int = 20

    @classmethod
    def load(cls, ctx: Any) -> "Settings":
        """Read every setting from *ctx*; unreadable values keep their default
        (a vault scope that cannot be read fails closed to no Vault access)."""
        if ctx is None:
            return cls()
        values: Dict[str, Any] = {}
        for field in fields(cls):
            parse = _PARSERS[field.name]
            try:
                raw = ctx.get_config(field.name, field.default)
            except Exception:  # noqa: BLE001 - host config read failed
                values[field.name] = () if field.name == "vault_include_paths" else field.default
                continue
            values[field.name] = parse(raw, field.default)
        return cls(**values)

    @property
    def vault_scope(self) -> Optional[list]:
        return None if self.vault_include_paths is None else list(self.vault_include_paths)


_PARSERS: Dict[str, Callable[[Any, Any], Any]] = {
    "enabled": _bool,
    "transcript_chars": _int(2000, 200000),
    "min_score": _int(1, 10),
    "jev_gate_enabled": _bool,
    "max_nudges_per_day": _int(0, 50),
    "allow_bot_chat_fallback": _bool,
    "allow_push_fallback": _bool,
    "serendipity_enabled": _bool,
    "memory_source": _choice(signals.MEMORY_SOURCES),
    "vault_path": _optional_str,
    "vault_include_paths": _path_list,
    "spontaneous_jitter": _bool,
    "scheduler_enabled": _bool,
    "scheduler_interval_minutes": _int(5, 1440),
}

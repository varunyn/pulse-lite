"""Where this profile's Hermes home, plugin data and config live."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Dict, Optional

PLUGIN_ID = "pulse-lite"
PLUGIN_DIR = Path(__file__).resolve().parent.parent


def home() -> Path:
    """The Hermes home (root or profile) this plugin copy belongs to.

    Derived from the plugin's own location first, which is always
    `<home>/plugins/<name>` or `<home>/profiles/<p>/plugins/<name>`. The
    host override and $HERMES_HOME can name a different home (root vs
    profile) depending on which process asks, so they are fallbacks only.
    """
    if PLUGIN_DIR.parent.name == "plugins":
        return PLUGIN_DIR.parent.parent
    try:
        from hermes_constants import get_hermes_home_override  # type: ignore
        override = get_hermes_home_override()
        if override:
            return Path(override)
    except Exception:  # noqa: BLE001 - not running inside Hermes
        pass
    return Path(os.environ.get("HERMES_HOME") or Path.home() / ".hermes")


def profile_name(hermes_home: Path) -> str:
    """The profile name for `<root>/profiles/<name>`, '' for the root home."""
    return hermes_home.name.lower() if hermes_home.parent.name == "profiles" else ""


def deployment_root(hermes_home: Path) -> Path:
    """The root Hermes home shared by every profile."""
    return hermes_home.parent.parent if hermes_home.parent.name == "profiles" else hermes_home


def data_dir() -> Path:
    path = home() / "pulse-lite"
    path.mkdir(parents=True, exist_ok=True)
    return path


def db_path() -> Path:
    return data_dir() / "pulse-lite.db"


def read_config(hermes_home: Optional[Path] = None) -> Dict[str, Any]:
    """The config.yaml of *hermes_home* (default: this home), or {} when it
    is missing or unreadable."""
    try:
        import yaml  # type: ignore
        loaded = yaml.safe_load(((hermes_home or home()) / "config.yaml").read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001 - diagnostics only
        return {}
    return loaded if isinstance(loaded, dict) else {}


def dotenv(path: Path) -> Dict[str, str]:
    """`NAME=value` pairs of a `.env` file, or {} when it cannot be read."""
    values: Dict[str, str] = {}
    try:
        for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                name, value = line.split("=", 1)
                values[name.strip()] = value.strip().strip('"').strip("'")
    except OSError:
        pass
    return values


def section(config: Any, *keys: str) -> Dict[str, Any]:
    """The mapping at *keys* in a loaded config; {} where any level is missing
    or is not a mapping (a hand-edited config can hold anything)."""
    node = config
    for key in keys:
        node = node.get(key) if isinstance(node, dict) else None
    return node if isinstance(node, dict) else {}


def plugin_entry(config: Dict[str, Any]) -> Dict[str, Any]:
    """`plugins.entries.pulse-lite` from a loaded config."""
    return section(config, "plugins", "entries", PLUGIN_ID)

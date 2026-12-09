"""Local time for the plugin: one timezone, quiet hours, and day keys."""
from __future__ import annotations

from datetime import datetime
from zoneinfo import ZoneInfo

TIMEZONE = "America/Chicago"
TZ = ZoneInfo(TIMEZONE)

QUIET_START_HOUR = 22  # nothing goes out 22:00-07:00 local time
QUIET_END_HOUR = 7
QUIET_HOURS_LABEL = f"{QUIET_START_HOUR:02d}:00-{QUIET_END_HOUR:02d}:00 {TIMEZONE}"


def now() -> datetime:
    """The current local time. Every module reads the clock through here."""
    return datetime.now(TZ)


def from_ts(ts: float) -> datetime:
    return datetime.fromtimestamp(ts, TZ)


def day_key(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d")


def in_quiet_hours(dt: datetime) -> bool:
    return dt.hour >= QUIET_START_HOUR or dt.hour < QUIET_END_HOUR


def clock_label(ts: float) -> str:
    """A local wall-clock label such as '2:05 PM'."""
    return from_ts(ts).strftime("%I:%M %p").lstrip("0")

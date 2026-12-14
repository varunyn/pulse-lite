"""Local time for the plugin: one timezone, quiet hours, and day keys."""
from __future__ import annotations

import re
from datetime import datetime, time as dtime, timedelta
from typing import Any, Optional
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


_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_MINUTE_RE = re.compile(r"\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}")


def parse_local(value: Any, *, end_of_day: bool = False) -> Optional[float]:
    """A local `YYYY-MM-DD` or `YYYY-MM-DDTHH:MM` as a timestamp, else None.

    A bare date means its first instant, or with *end_of_day* the first
    instant of the next day (an exclusive end).
    """
    if not isinstance(value, str):
        return None
    raw = value.strip()
    try:
        if _DATE_RE.fullmatch(raw):
            day = datetime.combine(datetime.strptime(raw, "%Y-%m-%d").date(), dtime(), TZ)
            return (day + timedelta(days=1) if end_of_day else day).timestamp()
        if _MINUTE_RE.fullmatch(raw):
            return datetime.strptime(raw[:10] + "T" + raw[11:16], "%Y-%m-%dT%H:%M").replace(tzinfo=TZ).timestamp()
    except ValueError:
        return None
    return None


def day_start(dt: datetime) -> float:
    """The first instant of *dt*'s local day."""
    return dt.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()

"""Topic identity, due dates, and which open items may reach the gate."""
from __future__ import annotations

import re
import sqlite3
import time
import unicodedata
from datetime import date, datetime
from itertools import islice
from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple

TOPIC_COOLDOWN_DAYS = 7


def topic_key(item: Dict[str, Any]) -> str:
    """Canonical topic key (strip + lower, matching what the gate sees)."""
    return str(item.get("topic") or "").strip().lower()


def _tokens(topic: str) -> set[str]:
    """Word tokens: runs of letter/mark/number characters.

    Combining marks (category M) stay attached to their base character, so
    Devanagari vowel signs remain part of the token ('कुल' vs 'काल') instead
    of being dropped as a plain \\w+ scan would. Symbols and emoji are not
    word characters: a shared decorative emoji neither counts toward overlap
    ('hawaii weather 🔥' is not 'hawaii trip 🔥') nor fuses with a word
    ('trip✈️' still contains 'trip'). Variation selectors are dropped too.
    Symbols that *name* a topic are handled by `_name_symbols()`.
    """
    text = str(topic or "").lower().replace("︎", "").replace("️", "")
    tokens: set[str] = set()
    current: List[str] = []
    for char in text:
        if unicodedata.category(char)[0] in "LMN":
            current.append(char)
        elif current:
            tokens.add("".join(current))
            current = []
    if current:
        tokens.add("".join(current))
    return tokens


def _name_symbols(topic: str) -> Tuple[str, ...]:
    """Symbols that distinguish otherwise identical word tokens.

    Only symbols attached to a one-character word chunk count, because there
    they are part of the name ('C++' vs 'C#' vs 'C'); symbols on longer words
    or standing alone are decorative. '+'/'#' count alongside Unicode symbols.
    """
    symbols: List[str] = []
    for chunk in str(topic or "").lower().split():
        if len([c for c in chunk if unicodedata.category(c)[0] in "LMN"]) != 1:
            continue
        symbols.extend(c for c in chunk if unicodedata.category(c)[0] == "S" or c in "+#")
    return tuple(symbols)


def same_topic(topic: str, other: str) -> bool:
    """True only when two topics are the same or genuinely equivalent.

    A single shared word is not enough: 'hawaii trip' must not match
    'hawaii weather', nor a one-word 'hawaii' match 'hawaii trip'. Topics
    match on identical surfaces, identical token sets (any order, same name
    symbols), or at least two shared tokens with Jaccard overlap >= 0.5
    ('hawaii trip' vs 'hawaii trip planning').
    """
    surface = " ".join(str(topic or "").lower().split())
    if surface and surface == " ".join(str(other or "").lower().split()):
        return True
    mine, theirs = _tokens(topic), _tokens(other)
    if not mine or not theirs:
        return False
    if mine == theirs:
        return _name_symbols(topic) == _name_symbols(other)
    overlap = mine & theirs
    return len(overlap) >= 2 and len(overlap) / len(mine | theirs) >= 0.5


_ISO_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_ISO_DATETIME_RE = re.compile(
    r"\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:[Zz]|[+-]\d{2}:?\d{2})?"
)


def parse_due_date(due_value: Any, local_tz: Any = None) -> Optional[date]:
    """An item's `due` as a local calendar date, or None."""
    if isinstance(due_value, datetime):
        if due_value.tzinfo is not None and local_tz is not None:
            return due_value.astimezone(local_tz).date()
        return due_value.date()
    if isinstance(due_value, date):
        return due_value
    if not isinstance(due_value, str):
        return None
    raw = due_value.strip()
    try:
        if _ISO_DATE_RE.fullmatch(raw):
            return date.fromisoformat(raw)
        if _ISO_DATETIME_RE.fullmatch(raw):
            dt = datetime.fromisoformat(raw)
            if dt.tzinfo is not None and local_tz is not None:
                return dt.astimezone(local_tz).date()
            return dt.date()
    except ValueError:
        return None
    return None


def recently_nudged_topics(conn: sqlite3.Connection, now: float) -> List[str]:
    """Distinct normalized topics with an item nudged inside the cooldown window."""
    rows = conn.execute(
        "SELECT DISTINCT topic FROM items WHERE last_nudged_at >= ? AND topic != ''",
        (now - TOPIC_COOLDOWN_DAYS * 86400,),
    ).fetchall()
    return list(dict.fromkeys(
        normalized for (raw,) in rows if (normalized := str(raw or "").strip().lower())
    ))


class OpenItemSelector:
    """Single owner of open-item gate eligibility and per-topic deduplication.

    An item is eligible when it is not snoozed and its topic is not on
    cooldown, unless it is due today or overdue. Eligibility is decided
    *before* a topic is taken, so a newer ineligible row never hides an older
    eligible row on the same topic, and cooldown-blocked topics never use up
    slots in the bounded candidate pool.
    """

    def __init__(self, conn: sqlite3.Connection, now_dt: datetime, *, now: Optional[float] = None):
        self.now = time.time() if now is None else now
        self.today = now_dt.date()
        self.local_tz = now_dt.tzinfo
        self.nudged_topics = recently_nudged_topics(conn, self.now)
        self._taken: set[str] = set()

    def _due_by_today(self, item: Dict[str, Any]) -> bool:
        due = parse_due_date(item.get("due"), local_tz=self.local_tz)
        return due is not None and due <= self.today

    def is_eligible(self, item: Dict[str, Any]) -> bool:
        if float(item.get("snooze_until") or 0) > self.now:
            return False
        key = topic_key(item)
        cooling = key and any(same_topic(key, nudged) for nudged in self.nudged_topics)
        return not cooling or self._due_by_today(item)

    def accept(self, item: Dict[str, Any]) -> bool:
        """True if *item* is eligible and its topic has not been taken yet."""
        if not self.is_eligible(item):
            return False
        key = topic_key(item)
        if key:
            if key in self._taken:
                return False
            self._taken.add(key)
        return True

    def select(self, items: Iterable[Dict[str, Any]], limit: int) -> Iterator[Dict[str, Any]]:
        return islice((item for item in items if self.accept(item)), limit)

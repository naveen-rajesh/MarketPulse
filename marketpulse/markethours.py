"""Is the US stock market open right now?

Regular session only: Mon–Fri 9:30–16:00 New York time. Exchange holidays
aren't listed here on purpose (the list changes every year); instead the live
room falls back to crypto if stock trades stop arriving while we think the
market is open, which also covers half-days and outages.
"""
from __future__ import annotations

from datetime import datetime, time, timedelta
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
OPEN, CLOSE = time(9, 30), time(16, 0)


def is_open(now: datetime | None = None) -> bool:
    t = (now or datetime.now(tz=NY)).astimezone(NY)
    return t.weekday() < 5 and OPEN <= t.time() < CLOSE


def next_open(now: datetime | None = None) -> datetime:
    t = (now or datetime.now(tz=NY)).astimezone(NY)
    day = t.date()
    if t.weekday() < 5 and t.time() < OPEN:
        return datetime.combine(day, OPEN, NY)
    day += timedelta(days=1)
    while day.weekday() >= 5:
        day += timedelta(days=1)
    return datetime.combine(day, OPEN, NY)


def next_close(now: datetime | None = None) -> datetime:
    t = (now or datetime.now(tz=NY)).astimezone(NY)
    return datetime.combine(t.date(), CLOSE, NY)

"""India-time calendar helpers.

GitHub Actions runners use UTC, where ``date.today()`` is still yesterday's
date until 05:30 IST. Meter days, reports and stored dates all follow the
Indian calendar, so take "today" from here instead.
"""
from datetime import date, datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))


def today_ist() -> date:
    return datetime.now(IST).date()

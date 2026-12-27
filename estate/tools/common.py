"""What the scripts of this folder share: the folders, the days and how a file is
written."""

import datetime as dt
from pathlib import Path

ESTATE = Path(__file__).resolve().parent.parent
DELIVERIES = ESTATE / "deliveries"

FRIDAY = dt.date(2026, 3, 27)
MONDAY = dt.date(2026, 3, 30)
TUESDAY = dt.date(2026, 3, 31)
WEDNESDAY = dt.date(2026, 4, 1)
DAYS = [FRIDAY, MONDAY, TUESDAY, WEDNESDAY]


def put(day, path, content):
    """Write one delivered file. Text is given with \\n and written as it is."""
    target = DELIVERIES / day.isoformat() / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content if isinstance(content, bytes) else content.encode("utf-8"))


def working_days(first, last):
    day = first
    while day <= last:
        if day.weekday() < 5:
            yield day
        day += dt.timedelta(days=1)

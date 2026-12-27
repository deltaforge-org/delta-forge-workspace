"""What the models share: the days, and the files of a folder up to a day."""

import re
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

ESTATE = Path(__file__).resolve().parent.parent
DAYS = sorted(folder.name for folder in (ESTATE / "deliveries").iterdir())


def money(value, places="0.01"):
    return Decimal(value).quantize(Decimal(places), ROUND_HALF_UP)


def versions(day, folder, pattern):
    """The files of a folder of the outbox up to a day: {name: [content, ...]},
    each file's versions in the order they came."""
    found = {}
    for each in DAYS:
        if each > day:
            break
        below = ESTATE / "deliveries" / each / folder
        for path in sorted(below.rglob("*")) if below.is_dir() else []:
            name = path.relative_to(below).as_posix()
            if path.is_file() and re.search(pattern, name):
                found.setdefault(name, []).append(path.read_bytes())
    return found

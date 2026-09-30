"""Parsing of the GDELT master file index.

The index page at https://data.gdeltproject.org/events/ is the authoritative
list of what exists, and it carries a size and an MD5 for every file, so no
separate manifest is needed. Sizes are rounded to one decimal, so treat them
as an estimate until the real Content-Length arrives.
"""

from __future__ import annotations

import calendar
import re
from dataclasses import dataclass
from datetime import date
from typing import Iterable, List, Optional, Tuple

from .datasets import BASE_URL, DATASETS, Dataset, parse_day
from .download import request

ENTRY_RE = re.compile(
    r'<A HREF="(?P<name>[^"]+)"[^>]*>[^<]*</A>\s*'
    r"\((?P<size>[\d.]+)(?P<unit>[KMGT]?B)\)\s*"
    r"\(MD5:\s*(?P<md5>[0-9a-fA-F]{32})\)"
)

UNITS = {"B": 1, "KB": 1024, "MB": 1024**2, "GB": 1024**3, "TB": 1024**4}


@dataclass(frozen=True)
class Entry:
    name: str
    size: int
    md5: str
    dataset: str
    period: Optional[str]

    @property
    def url(self) -> str:
        return BASE_URL + self.name

    @property
    def sort_key(self) -> str:
        return self.period or "0"


def parse_index(html: str) -> List[Entry]:
    """Turn the index page into entries tagged with the dataset they belong to."""
    entries = []
    for match in ENTRY_RE.finditer(html):
        name = match.group("name")
        dataset = next((d for d in DATASETS if d.pattern.match(name)), None)
        if dataset is None:
            continue
        # Only the period-based patterns capture a group; the single master
        # file pattern captures nothing, so it has no period.
        found = dataset.pattern.match(name)
        period = found.group(1) if found and dataset.pattern.groups else None
        entries.append(
            Entry(
                name=name,
                size=int(float(match.group("size")) * UNITS[match.group("unit")]),
                md5=match.group("md5").lower(),
                dataset=dataset.key,
                period=period,
            )
        )
    return entries


def fetch_index() -> List[Entry]:
    with request("https://data.gdeltproject.org/events/") as response:
        return parse_index(response.read().decode("utf-8", errors="replace"))


def period_bounds(period: Optional[str]) -> Tuple[date, date]:
    """Inclusive first and last day covered by a file's period key."""
    if period is None:
        raise ValueError("master file has no period")
    if len(period) == 8:
        day = date(int(period[:4]), int(period[4:6]), int(period[6:8]))
        return day, day
    if len(period) == 6:
        year, month = int(period[:4]), int(period[4:6])
        return (
            date(year, month, 1),
            date(year, month, calendar.monthrange(year, month)[1]),
        )
    year = int(period)
    return date(year, 1, 1), date(year, 12, 31)


def clamp(dataset: Dataset, start: Optional[date], end: Optional[date]) -> Tuple[date, date]:
    """Narrow a requested window to what the dataset can actually provide."""
    first = parse_day(dataset.first) if dataset.first else date.min
    last = parse_day(dataset.last) if dataset.last else date.today()
    lo = max(start, first) if start else first
    hi = min(end, last) if end else last
    return lo, hi


def select(
    entries: Iterable[Entry],
    dataset: Dataset,
    start: Optional[date] = None,
    end: Optional[date] = None,
) -> List[Entry]:
    """Entries of one dataset whose period overlaps the requested window."""
    lo, hi = clamp(dataset, start, end)
    if not dataset.pattern.groups:
        # Single-file dataset: all of it, if the window touches its range.
        first = parse_day(dataset.first) if dataset.first else date.min
        last = parse_day(dataset.last) if dataset.last else date.today()
        if lo > last or hi < first:
            return []
        return [e for e in entries if e.dataset == dataset.key]

    chosen = []
    for entry in entries:
        if entry.dataset != dataset.key or entry.period is None:
            continue
        first, last = period_bounds(entry.period)
        if last >= lo and first <= hi:
            chosen.append(entry)
    chosen.sort(key=lambda e: e.sort_key)
    return chosen

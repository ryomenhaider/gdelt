"""The three GDELT event-table formats, verified against data.gdeltproject.org.

Adding a GDELT table means adding one entry here; nothing else changes.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from typing import Optional, Tuple

BASE_URL = "https://data.gdeltproject.org/events/"


def parse_day(value: str) -> date:
    """Parse a YYYYMMDD dataset bound or a YYYY-MM-DD one.

    date.fromisoformat only learned the basic format in 3.11 and we ship 3.9.
    """
    if "-" in value:
        return date.fromisoformat(value)
    return date(int(value[:4]), int(value[4:6]), int(value[6:8]))

# GDELT 1.0 event schema, 58 tab-separated columns, no header row.
EVENT_COLUMNS = (
    "GLOBALEVENTID",
    "SQLDATE",
    "MonthYear",
    "Year",
    "FractionDate",
    "Actor1Code",
    "Actor1Name",
    "Actor1CountryCode",
    "Actor1KnownGroupCode",
    "Actor1EthnicCode",
    "Actor1Religion1Code",
    "Actor1Religion2Code",
    "Actor1Type1Code",
    "Actor1Type2Code",
    "Actor1Type3Code",
    "Actor2Code",
    "Actor2Name",
    "Actor2CountryCode",
    "Actor2KnownGroupCode",
    "Actor2EthnicCode",
    "Actor2Religion1Code",
    "Actor2Religion2Code",
    "Actor2Type1Code",
    "Actor2Type2Code",
    "Actor2Type3Code",
    "IsRootEvent",
    "EventCode",
    "EventBaseCode",
    "EventRootCode",
    "QuadClass",
    "GoldsteinScale",
    "NumMentions",
    "NumSources",
    "NumArticles",
    "AvgTone",
    "Actor1Geo_Type",
    "Actor1Geo_FullName",
    "Actor1Geo_CountryCode",
    "Actor1Geo_ADM1Code",
    "Actor1Geo_Lat",
    "Actor1Geo_Long",
    "Actor1Geo_FeatureID",
    "Actor2Geo_Type",
    "Actor2Geo_FullName",
    "Actor2Geo_CountryCode",
    "Actor2Geo_ADM1Code",
    "Actor2Geo_Lat",
    "Actor2Geo_Long",
    "Actor2Geo_FeatureID",
    "ActionGeo_Type",
    "ActionGeo_FullName",
    "ActionGeo_CountryCode",
    "ActionGeo_ADM1Code",
    "ActionGeo_Lat",
    "ActionGeo_Long",
    "ActionGeo_FeatureID",
    "DATEADDED",
    "SOURCEURL",
)

EVENT_INTS = frozenset(
    {
        "GLOBALEVENTID",
        "SQLDATE",
        "MonthYear",
        "Year",
        "IsRootEvent",
        "EventCode",
        "EventBaseCode",
        "EventRootCode",
        "QuadClass",
        "NumMentions",
        "NumSources",
        "NumArticles",
        "DATEADDED",
    }
)

EVENT_FLOATS = frozenset(
    {
        "FractionDate",
        "GoldsteinScale",
        "AvgTone",
        "Actor1Geo_Lat",
        "Actor1Geo_Long",
        "Actor2Geo_Lat",
        "Actor2Geo_Long",
        "ActionGeo_Lat",
        "ActionGeo_Long",
    }
)

# GDELT MASTERREDUCEDV2, 17 columns, and the only format that ships a header.
REDUCED_COLUMNS = (
    "Date",
    "Source",
    "Target",
    "CAMEOCode",
    "NumEvents",
    "NumArts",
    "QuadClass",
    "Goldstein",
    "SourceGeoType",
    "SourceGeoLat",
    "SourceGeoLong",
    "TargetGeoType",
    "TargetGeoLat",
    "TargetGeoLong",
    "ActionGeoType",
    "ActionGeoLat",
    "ActionGeoLong",
)

REDUCED_INTS = frozenset(
    {
        "Date",
        "CAMEOCode",
        "NumEvents",
        "NumArts",
        "QuadClass",
        "SourceGeoType",
        "TargetGeoType",
        "ActionGeoType",
    }
)

REDUCED_FLOATS = frozenset(
    {
        "Goldstein",
        "SourceGeoLat",
        "SourceGeoLong",
        "TargetGeoLat",
        "TargetGeoLong",
        "ActionGeoLat",
        "ActionGeoLong",
    }
)


@dataclass(frozen=True)
class Dataset:
    key: str
    title: str
    blurb: str
    pattern: re.Pattern[str]
    columns: Tuple[str, ...]
    ints: frozenset[str]
    floats: frozenset[str]
    has_header: bool
    date_column: str
    partitions: Tuple[str, ...]
    first: Optional[str]
    last: Optional[str]

    @property
    def width(self) -> int:
        return len(self.columns)


DAILY = Dataset(
    key="events",
    title="GDELT 1.0 events (daily)",
    blurb="2013-04-01 to today · 58 columns · 7MB per day",
    pattern=re.compile(r"^(\d{8})\.export\.CSV\.zip$"),
    columns=EVENT_COLUMNS,
    ints=EVENT_INTS,
    floats=EVENT_FLOATS,
    has_header=False,
    date_column="SQLDATE",
    partitions=("year", "date"),
    first="20130401",
    last=None,
)

HISTORY = Dataset(
    key="history",
    title="Historical events (monthly / yearly)",
    blurb="1979 to 2013-03 · 57 columns · same as daily minus SOURCEURL",
    pattern=re.compile(r"^(\d{4}|\d{6})\.zip$"),
    columns=EVENT_COLUMNS[:-1],
    ints=EVENT_INTS,
    floats=EVENT_FLOATS,
    has_header=False,
    date_column="SQLDATE",
    partitions=("year",),
    first="19790101",
    last="20130331",
)

MASTER = Dataset(
    key="master",
    title="MASTERREDUCED V2 (all years, one file)",
    blurb="1979 to 2013 · 17 columns · aggregated · 1.1GB",
    pattern=re.compile(r"^GDELT\.MASTERREDUCEDV2\.1979-2013\.zip$"),
    columns=REDUCED_COLUMNS,
    ints=REDUCED_INTS,
    floats=REDUCED_FLOATS,
    has_header=True,
    date_column="Date",
    partitions=("year",),
    first="19790101",
    last="20130331",
)

DATASETS = (DAILY, HISTORY, MASTER)
BY_KEY = {d.key: d for d in DATASETS}

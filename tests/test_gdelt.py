import zipfile
from datetime import date
from pathlib import Path

import pytest
from gdelt_tui.convert import convert, period_dirs
from gdelt_tui.datasets import BY_KEY, DAILY, HISTORY, MASTER, parse_day
from gdelt_tui.index import Entry, parse_index, period_bounds, select


def test_parse_day_accepts_both_iso_forms():
    """Date.fromisoformat only learned the basic YYYYMMDD form in 3.11."""
    assert parse_day("20130401") == date(2013, 4, 1)
    assert parse_day("2013-04-01") == date(2013, 4, 1)


def test_cli_imports_and_parses():
    """The CLI is only loaded by the console script, so import it explicitly."""
    from gdelt_tui import cli

    args = cli.build_parser().parse_args(["--dataset", "events", "--start", "2024-01-15"])
    assert args.dataset == "events"
    assert args.start == date(2024, 1, 15)
    assert args.batch_size == 250_000


def test_cli_defaults_to_a_small_window_for_daily_events():
    from gdelt_tui import cli

    first, last = cli.default_window(DAILY)
    assert (last - first).days == 6


@pytest.mark.parametrize(
    "period,expected",
    [
        ("20130401", ["year=2013", "date=2013-04-01"]),
        ("201303", ["year=2013", "month=03"]),
        ("1979", ["year=1979"]),
    ],
)
def test_period_dirs(period, expected):
    assert period_dirs(period) == expected

INDEX = """
<HTML><BODY>
<LI><A HREF="md5sums">md5sums</A>
<LI><A HREF="filesizes">filesizes</A>
<LI><A HREF="GDELT.MASTERREDUCEDV2.1979-2013.zip">GDELT.MASTERREDUCEDV2.1979-2013.zip</A> (1.1GB) (MD5: f6fcb7e955e35f93c9dae427c07b545d)
<LI><A HREF="20130401.export.CSV.zip">20130401.export.CSV.zip</A> (6.1MB) (MD5: d3313a8ca0221b55914142a5791111ab)
<LI><A HREF="20130402.export.CSV.zip">20130402.export.CSV.zip</A> (1.4MB) (MD5: aa809d167a303b04191d57e87cea2292)
<LI><A HREF="1979.zip">1979.zip</A> (13.6MB) (MD5: 7fb1b6ff781aea3d441abf512dc5e0f9)
<LI><A HREF="201303.zip">201303.zip</A> (5.0MB) (MD5: 2bc4c6a1c4d4dd8ea5b1c0e77b8a1234)
</BODY></HTML>
"""


def entries():
    return parse_index(INDEX)


def test_index_tags_each_dataset():
    found = {e.name: e.dataset for e in entries()}
    assert found["GDELT.MASTERREDUCEDV2.1979-2013.zip"] == "master"
    assert found["20130401.export.CSV.zip"] == "events"
    assert found["1979.zip"] == "history"
    assert "md5sums" not in found


def test_index_reads_size_and_md5():
    entry = next(e for e in entries() if e.name == "1979.zip")
    assert entry.md5 == "7fb1b6ff781aea3d441abf512dc5e0f9"
    assert entry.period == "1979"
    # 13.6MB is a rounded value coming straight off the index page.
    assert entry.size == pytest.approx(13.6 * 1024**2, rel=0.01)


def test_master_has_no_period_and_builds_a_url():
    entry = next(e for e in entries() if e.dataset == "master")
    assert entry.period is None
    assert entry.url.endswith("GDELT.MASTERREDUCEDV2.1979-2013.zip")


@pytest.mark.parametrize(
    "period,expected",
    [
        ("1979", (date(1979, 1, 1), date(1979, 12, 31))),
        ("201303", (date(2013, 3, 1), date(2013, 3, 31))),
        ("20130401", (date(2013, 4, 1), date(2013, 4, 1))),
    ],
)
def test_period_bounds(period, expected):
    assert period_bounds(period) == expected


def test_select_filters_by_dataset_and_window():
    found = entries()
    picked = select(found, DAILY, date(2013, 4, 2), date(2013, 4, 2))
    assert [e.name for e in picked] == ["20130402.export.CSV.zip"]


def test_select_includes_a_file_that_merely_overlaps():
    # The whole of 1979 fits inside a window that starts in December 1978.
    picked = select(entries(), HISTORY, date(1978, 12, 25), date(1979, 1, 5))
    assert [e.name for e in picked] == ["1979.zip"]


def test_select_clamps_to_the_dataset_range():
    # History stops in March 2013, so a 2020 window selects nothing.
    assert select(entries(), HISTORY, date(2020, 1, 1), date(2020, 12, 31)) == []


def test_select_master_is_all_or_nothing():
    assert len(select(entries(), MASTER, date(2000, 1, 1), date(2000, 1, 2))) == 1
    assert select(entries(), MASTER, date(2020, 1, 1), date(2020, 1, 2)) == []


def test_schema_widths_match_the_published_tables():
    assert MASTER.width == 17
    assert HISTORY.width == 57
    assert DAILY.width == 58
    # History is the daily table without SOURCEURL.
    assert HISTORY.columns == DAILY.columns[:-1]
    assert MASTER.has_header and not HISTORY.has_header and not DAILY.has_header


def _row(**overrides):
    """One GDELT 1.0 event row, 58 tab-separated fields."""
    fields = [""] * 58
    fields[0] = "253461011"
    fields[1] = "20130402"
    fields[2] = "201304"
    fields[3] = "2013"
    fields[4] = "2013.2575"
    fields[5] = "AFG"
    fields[29] = "1"
    fields[30] = "2.8"
    fields[31] = "6"
    fields[57] = "http://example.com/a"
    for index, value in overrides.items():
        fields[index] = value
    return "\t".join(fields)


def _zip(path: Path, member: str, text: str) -> Path:
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr(member, text)
    return path


def test_convert_daily_partitions_by_the_file_period(tmp_path):
    archive = _zip(
        tmp_path / "20130402.export.CSV.zip", "20130402.export.CSV", _row() + "\n"
    )
    out = tmp_path / "parquet"
    rows, invalid = convert(
        archive, BY_KEY["events"], out, period="20130402", batch_size=10
    )

    assert (rows, invalid) == (1, 0)
    part = out / "year=2013" / "date=2013-04-02" / "part-00000.parquet"
    assert part.exists()

    import polars as pl

    frame = pl.read_parquet(part)
    assert frame.height == 1
    assert frame["SOURCEURL"][0] == "http://example.com/a"
    assert frame["QuadClass"][0] == 1
    assert frame["GoldsteinScale"][0] == pytest.approx(2.8)


def test_late_rows_stay_in_the_period_of_the_file_they_came_from(tmp_path):
    """GDELT export files carry reprocessed events from other days.

    Those rows must not drag a 2013 download into year=2002.
    """
    old = _row()
    old_fields = old.split("\t")
    old_fields[1] = "20030404"
    old_fields[2] = "200304"
    old_fields[3] = "2003"

    archive = _zip(
        tmp_path / "20130402.export.CSV.zip",
        "20130402.export.CSV",
        _row() + "\n" + "\t".join(old_fields) + "\n",
    )
    out = tmp_path / "parquet"
    rows, _ = convert(archive, BY_KEY["events"], out, period="20130402", batch_size=10)

    assert rows == 2
    assert (out / "year=2013" / "date=2013-04-02" / "part-00000.parquet").exists()
    assert not (out / "year=2002").exists()


def test_convert_counts_ragged_rows(tmp_path):
    good = "\t".join(["1"] + ["0"] * 57)
    archive = _zip(tmp_path / "x.zip", "x.export.CSV", good + "\nonly\ttwo\tfields\n")
    rows, invalid = convert(
        archive, BY_KEY["events"], tmp_path / "out", period="20130402", batch_size=10
    )
    assert (rows, invalid) == (1, 1)


def test_yearly_and_monthly_periods_choose_their_own_precision(tmp_path):
    # history is the daily schema minus SOURCEURL, so 57 fields not 58.
    text = "\t".join(_row().split("\t")[:-1]) + "\n"
    archive = _zip(tmp_path / "1979.zip", "1979.csv", text)
    out = tmp_path / "out"
    rows, invalid = convert(archive, BY_KEY["history"], out, period="1979", batch_size=10)
    assert (rows, invalid) == (1, 0)
    assert (out / "year=1979" / "part-00000.parquet").exists()

    out2 = tmp_path / "out2"
    convert(archive, BY_KEY["history"], out2, period="201303", batch_size=10)
    assert (out2 / "year=2013" / "month=03" / "part-00000.parquet").exists()


def test_convert_master_skips_the_header_and_applies_the_date_filter(tmp_path):
    header = "\t".join(MASTER.columns)
    early = ["19790101", "A", "B", "1", "1", "1", "1", "0.5"] + ["0"] * 9
    late = ["20130101", "A", "B", "1", "1", "1", "1", "0.5"] + ["0"] * 9
    text = header + "\n" + "\t".join(early) + "\n" + "\t".join(late) + "\n"

    archive = _zip(tmp_path / "m.zip", "m.txt", text)
    out = tmp_path / "out"
    rows, _ = convert(
        archive, MASTER, out, period=None, batch_size=10, start=19790101, end=19791231
    )

    assert rows == 1
    assert (out / "year=1979" / "part-00000.parquet").exists()
    assert not (out / "year=2013").exists()


def test_entry_dataset_membership_matches_every_pattern():
    for name, dataset, period in [
        ("20130401.export.CSV.zip", "events", "20130401"),
        ("1979.zip", "history", "1979"),
        ("201303.zip", "history", "201303"),
        ("GDELT.MASTERREDUCEDV2.1979-2013.zip", "master", None),
    ]:
        entry = Entry(name, 1, "0" * 32, dataset, period)
        assert entry.sort_key

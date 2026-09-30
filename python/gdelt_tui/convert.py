"""TSV inside GDELT zips to partitioned Parquet.

Partitioning follows the *file* period, not the date of each row. GDELT export
files are rolling snapshots that carry late-arriving events from older days, so
partitioning by the row's own SQLDATE scatters one download across years.
"""

from __future__ import annotations

import io
import zipfile
from collections import defaultdict
from pathlib import Path
from typing import Callable, Dict, Iterator, List, Optional, Tuple

import polars as pl

from .datasets import Dataset

NULLS = {"", "NULL", "null", "\\N"}


def _clean(value: str) -> Optional[str]:
    value = value.strip()
    return None if value in NULLS else value


def _batches(lines: Iterator[str], size: int) -> Iterator[List[str]]:
    batch: List[str] = []
    for line in lines:
        batch.append(line)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def _frame(rows: List[List[str]], dataset: Dataset, derive: bool) -> pl.DataFrame:
    columns = {
        name: [row[index] for row in rows]
        for index, name in enumerate(dataset.columns)
    }
    frame = pl.DataFrame(columns, strict=False)
    for name in dataset.ints:
        frame = frame.with_columns(pl.col(name).cast(pl.Int64, strict=False))
    for name in dataset.floats:
        frame = frame.with_columns(pl.col(name).cast(pl.Float64, strict=False))

    if derive:
        # Only the single-file table needs row-level partitioning; its date
        # column is a YYYYMMDD integer.
        stamp = pl.col(dataset.date_column).cast(pl.String, strict=False)
        frame = frame.with_columns(
            stamp.str.slice(0, 4).cast(pl.Int32, strict=False).alias("year")
        )
        if "date" in dataset.partitions:
            frame = frame.with_columns(
                stamp.str.strptime(pl.Date, "%Y%m%d", strict=False).alias("date")
            )
    return frame


def period_dirs(period: str) -> List[str]:
    """Hive directory names for a file's period, at whatever precision it has."""
    year = period[:4]
    if len(period) == 8:
        return [f"year={year}", f"date={year}-{period[4:6]}-{period[6:8]}"]
    if len(period) == 6:
        return [f"year={year}", f"month={period[4:6]}"]
    return [f"year={year}"]


def _write_part(directory: Path, frame: pl.DataFrame, parts: Dict) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    index = parts[directory]
    frame.write_parquet(directory / f"part-{index:05d}.parquet", compression="zstd")
    parts[directory] = index + 1


def _emit(
    frame: pl.DataFrame,
    dataset: Dataset,
    output: Path,
    parts: Dict,
    period: Optional[str],
) -> int:
    """Write one Parquet part per partition group; returns the row count."""
    if period is not None:
        directory = output
        for name in period_dirs(period):
            directory = directory / name
        _write_part(directory, frame, parts)
        return frame.height

    written = 0
    for key, group in frame.partition_by(dataset.partitions, as_dict=True).items():
        values = key if isinstance(key, tuple) else (key,)
        directory = output
        for name, value in zip(dataset.partitions, values):
            directory = directory / f"{name}={value}"
        _write_part(directory, group, parts)
        written += group.height
    return written


def convert(
    archive: Path,
    dataset: Dataset,
    output: Path,
    *,
    period: Optional[str] = None,
    batch_size: int = 250_000,
    start: Optional[int] = None,
    end: Optional[int] = None,
    progress: Optional[Callable[[int], None]] = None,
) -> Tuple[int, int]:
    """Convert one GDELT zip to Parquet. Returns (rows written, rows rejected).

    `period` is the file's period key (YYYY, YYYYMM or YYYYMMDD) and decides the
    output directory. Leave it None for a table that spans every year at once.
    """
    lo = start if start is not None else -1
    hi = end if end is not None else 99999999
    parts: Dict = defaultdict(int)
    written = 0
    invalid = 0
    seen = 0

    with zipfile.ZipFile(archive) as zf:
        members = [name for name in zf.namelist() if not name.endswith("/")]
        if len(members) != 1:
            raise RuntimeError(f"expected one file inside {archive.name}, got {members}")

        with zf.open(members[0]) as raw:
            text = io.TextIOWrapper(raw, encoding="utf-8", errors="replace", newline="")
            if dataset.has_header:
                text.readline()

            for batch in _batches(text, batch_size):
                rows = []
                for line in batch:
                    fields = line.rstrip("\r\n").split("\t")
                    if len(fields) != dataset.width:
                        invalid += 1
                        continue
                    rows.append([_clean(value) for value in fields])
                if not rows:
                    continue

                frame = _frame(rows, dataset, derive=period is None)
                if dataset.has_header:
                    frame = frame.filter(pl.col(dataset.date_column).is_between(lo, hi))
                if frame.is_empty():
                    continue

                written += _emit(frame, dataset, output, parts, period)
                seen += frame.height
                if progress is not None:
                    progress(seen)

    return written, invalid

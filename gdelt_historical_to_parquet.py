#!/usr/bin/env python3

from __future__ import annotations

import argparse
import zipfile
from collections import defaultdict
from pathlib import Path

import polars as pl


DEFAULT_INPUT = Path(
    "data/gdelt/events/raw/historical/GDELT.MASTERREDUCEDV2.1979-2013.zip"
)

DEFAULT_OUTPUT = Path("data/gdelt/events/normalized")

COLUMNS = [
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
]


def parse_args():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--input",
        type=Path,
        default=DEFAULT_INPUT,
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
    )

    parser.add_argument(
        "--start",
        default="20000101",
    )

    parser.add_argument(
        "--end",
        default="20130331",
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=100_000,
    )

    return parser.parse_args()


def process_batch(
    rows: list[list[bytes]],
    args,
    part_numbers,
) -> int:

    if not rows:
        return 0

    df = pl.DataFrame(
        rows,
        schema=COLUMNS,
        orient="row",
    )

    # Parse Date.
    df = df.with_columns(pl.col("Date").cast(pl.Int32, strict=False).alias("Date"))

    # Keep requested date range.
    df = df.filter(
        pl.col("Date").is_between(
            int(args.start),
            int(args.end),
        )
    )

    if df.is_empty():
        return 0

    # Extract year from YYYYMMDD.
    df = df.with_columns((pl.col("Date") // 10_000).cast(pl.Int32).alias("Year"))

    # Numeric columns.
    df = df.with_columns(
        pl.col("CAMEOCode").cast(pl.Int32, strict=False),
        pl.col("NumEvents").cast(pl.Int32, strict=False),
        pl.col("NumArts").cast(pl.Int32, strict=False),
        pl.col("QuadClass").cast(pl.Int8, strict=False),
        pl.col("Goldstein").cast(pl.Float32, strict=False),
        pl.col("SourceGeoType").cast(pl.Int8, strict=False),
        pl.col("SourceGeoLat").cast(pl.Float32, strict=False),
        pl.col("SourceGeoLong").cast(pl.Float32, strict=False),
        pl.col("TargetGeoType").cast(pl.Int8, strict=False),
        pl.col("TargetGeoLat").cast(pl.Float32, strict=False),
        pl.col("TargetGeoLong").cast(pl.Float32, strict=False),
        pl.col("ActionGeoType").cast(pl.Int8, strict=False),
        pl.col("ActionGeoLat").cast(pl.Float32, strict=False),
        pl.col("ActionGeoLong").cast(pl.Float32, strict=False),
    )

    written = 0

    for key, group in df.partition_by(
        "Year",
        as_dict=True,
    ).items():
        year = int(key[0] if isinstance(key, tuple) else key)

        output_dir = args.output / f"year={year}"

        output_dir.mkdir(
            parents=True,
            exist_ok=True,
        )

        part = part_numbers[year]

        output_file = output_dir / f"part-{part:06d}.parquet"

        group.write_parquet(
            output_file,
            compression="zstd",
        )

        part_numbers[year] += 1

        written += len(group)

    return written


def convert(args):

    if not args.input.exists():
        raise FileNotFoundError(args.input)

    args.output.mkdir(
        parents=True,
        exist_ok=True,
    )

    print("=" * 60)
    print("GDELT MASTERREDUCEDV2 → PARQUET")
    print("=" * 60)

    print(f"Input : {args.input}")
    print(f"Output: {args.output}")
    print(f"Range : {args.start} → {args.end}")

    print()

    total_read = 0
    total_written = 0
    total_invalid = 0
    total_outside = 0

    part_numbers = defaultdict(int)

    with zipfile.ZipFile(
        args.input,
        "r",
    ) as archive:
        target = next(
            (
                name
                for name in archive.namelist()
                if name.endswith("GDELT.MASTERREDUCEDV2.TXT")
            ),
            None,
        )

        if target is None:
            raise RuntimeError("GDELT.MASTERREDUCEDV2.TXT not found")

        print(f"[OPEN] {target}")
        print()

        with archive.open(
            target,
            "r",
        ) as source:
            # Read header.
            header = (
                source.readline()
                .decode(
                    "utf-8",
                    errors="replace",
                )
                .rstrip("\r\n")
            )

            header_columns = header.split("\t")

            print(f"[HEADER] {len(header_columns)} columns")

            print("[HEADER] " + " | ".join(header_columns))

            if len(header_columns) != 17:
                raise RuntimeError(f"Expected 17 columns, got {len(header_columns)}")

            print()

            batch = []

            for raw_line in source:
                total_read += 1

                fields = raw_line.rstrip(b"\r\n").split(b"\t")

                if len(fields) != 17:
                    total_invalid += 1
                    continue

                try:
                    event_date = int(fields[0])

                except ValueError:
                    total_invalid += 1
                    continue

                if event_date < int(args.start) or event_date > int(args.end):
                    total_outside += 1
                    continue

                batch.append(fields)

                if len(batch) >= args.batch_size:
                    total_written += process_batch(
                        batch,
                        args,
                        part_numbers,
                    )

                    batch.clear()

                    print(
                        f"\r"
                        f"Read: {total_read:,} | "
                        f"Written: "
                        f"{total_written:,} | "
                        f"Invalid: "
                        f"{total_invalid:,}",
                        end="",
                        flush=True,
                    )

            if batch:
                total_written += process_batch(
                    batch,
                    args,
                    part_numbers,
                )

    print()
    print()
    print("=" * 60)
    print("COMPLETE")
    print("=" * 60)

    print(f"Rows read          : {total_read:,}")

    print(f"Rows written       : {total_written:,}")

    print(f"Invalid rows       : {total_invalid:,}")

    print(f"Outside date range : {total_outside:,}")

    print()

    for year in sorted(part_numbers):
        print(f"{year}: {part_numbers[year]} part(s)")


if __name__ == "__main__":
    args = parse_args()

    convert(args)

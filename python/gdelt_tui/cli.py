"""Command line entry point and terminal UI."""

from __future__ import annotations

import argparse
import sys
import threading
from datetime import date, timedelta
from pathlib import Path
from typing import List, Optional

from . import runner
from ._native import Tui
from .datasets import DATASETS, Dataset, parse_day
from .index import Entry, fetch_index, select

DEFAULT_ROOT = Path("gdelt-data")
DEFAULT_BATCH = 250_000


def human(size: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.0f}{unit}" if unit == "B" else f"{size:.1f}{unit}"
        size /= 1024
    return f"{size:.1f}TB"


def parse_date(value: str) -> date:
    return date.fromisoformat(value.strip())


def default_window(dataset: Dataset) -> tuple[date, date]:
    """A window that is small by default, since the daily table is ~7MB a day."""
    today = date.today()
    if dataset.key == "events":
        start = max(parse_day(dataset.first), today - timedelta(days=6))
    else:
        start = parse_day(dataset.first)
    return start, today


def ask_date(tui: Tui, label: str, fallback: date) -> date:
    while True:
        answer = tui.field(label, fallback.isoformat())
        if answer is None:
            raise KeyboardInterrupt
        try:
            return parse_date(answer)
        except ValueError:
            tui.log(f"not a date: {answer!r}, expected YYYY-MM-DD")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gdelt-tui",
        description="Download the GDELT Global Database of Events and store it as Parquet.",
    )
    parser.add_argument(
        "-d",
        "--dataset",
        choices=[d.key for d in DATASETS],
        help="which GDELT table to fetch (default: ask in the TUI)",
    )
    parser.add_argument("--start", type=parse_date, help="first day to include (YYYY-MM-DD)")
    parser.add_argument("--end", type=parse_date, help="last day to include (YYYY-MM-DD)")
    parser.add_argument(
        "-o", "--output", type=Path, help="where to write data (default: ./gdelt-data)"
    )
    parser.add_argument(
        "--batch-size", type=int, default=DEFAULT_BATCH, help="rows per Parquet part"
    )
    parser.add_argument(
        "--no-tui", action="store_true", help="plain progress output instead of the TUI"
    )
    parser.add_argument(
        "--reconvert", action="store_true", help="re-convert files that are already downloaded"
    )
    return parser


def run_plain(entries: List[Entry], dataset: Dataset, args: argparse.Namespace) -> int:
    def log(message: str) -> None:
        print(message, flush=True)

    root: Path = args.output or DEFAULT_ROOT
    total = sum(e.size for e in entries)
    log(f"{dataset.title}: {len(entries)} files, about {human(total)}")
    result = runner.run(
        entries,
        dataset,
        root,
        log=log,
        batch_size=args.batch_size,
        start=int(args.start.strftime("%Y%m%d")) if args.start else None,
        end=int(args.end.strftime("%Y%m%d")) if args.end else None,
        skip_existing=not args.reconvert,
    )
    log(result.summary())
    for failure in result.failures:
        log(f"  {failure}")
    return 1 if result.failed else 0


def run_tui(args: argparse.Namespace) -> int:
    tui = Tui()

    dataset = None
    if args.dataset:
        dataset = next(d for d in DATASETS if d.key == args.dataset)
    else:
        picked = tui.menu(
            "which table?", [f"{d.title}  —  {d.blurb}" for d in DATASETS]
        )
        if picked is None:
            return 130
        dataset = DATASETS[picked]

    first, last = default_window(dataset)
    if args.start or args.end:
        start = args.start or first
        end = args.end or last
    else:
        start = ask_date(tui, "from (YYYY-MM-DD)", first)
        end = ask_date(tui, "to   (YYYY-MM-DD)", last)
        if start > end:
            tui.log("from is after to, swapping")
            start, end = end, start

    root: Path = args.output or Path(
        tui.field("save to", str(DEFAULT_ROOT)) or DEFAULT_ROOT
    )

    entries = fetch_index()
    chosen = select(entries, dataset, start, end)
    if not chosen:
        tui.log(f"nothing published for {dataset.key} between {start} and {end}")
        sink = tui.sink()
        sink.begin(0)
        sink.finish()
        tui.run()
        return 1

    total = sum(e.size for e in chosen)
    sink = tui.sink()
    sink.headline(
        f"{dataset.title} · {start} to {end} · {len(chosen)} files · about {human(total)}"
    )

    cancel = threading.Event()

    def work() -> None:
        runner.run(
            chosen,
            dataset,
            root,
            log=sink.log,
            sink=sink,
            cancel=cancel,
            batch_size=args.batch_size,
            start=int(start.strftime("%Y%m%d")),
            end=int(end.strftime("%Y%m%d")),
            skip_existing=not args.reconvert,
        )

    thread = threading.Thread(target=work, daemon=True)
    thread.start()

    completed = tui.run()
    if not completed:
        cancel.set()
        sink.status("cancelled — stopping after this file")
        thread.join()

    return 0 if completed else 130


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)

    if args.batch_size < 1:
        print("--batch-size must be at least 1", file=sys.stderr)
        return 2

    interactive = not args.no_tui and sys.stdout.isatty() and sys.stdin.isatty()

    if interactive:
        try:
            return run_tui(args)
        except KeyboardInterrupt:
            print()
            return 130

    dataset = next((d for d in DATASETS if d.key == args.dataset), DATASETS[0])
    if args.start is None and args.end is None and not interactive:
        first, last = default_window(dataset)
        args.start, args.end = first, last
    return run_plain(select(fetch_index(), dataset, args.start, args.end), dataset, args)


if __name__ == "__main__":
    sys.exit(main())

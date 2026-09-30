"""Drives a batch of GDELT files: fetch, verify, convert, report."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from threading import Event
from typing import Callable, List, Optional

from .convert import convert
from .datasets import Dataset
from .download import download
from .index import Entry

Logger = Callable[[str], None]


@dataclass
class Result:
    downloaded: int = 0
    skipped: int = 0
    failed: int = 0
    rows: int = 0
    invalid: int = 0
    failures: List[str] = field(default_factory=list)

    def summary(self) -> str:
        return (
            f"downloaded {self.downloaded} · already had {self.skipped} · "
            f"failed {self.failed} · {self.rows:,} rows"
            + (f" · {self.invalid:,} rejected" if self.invalid else "")
        )


def raw_path(root: Path, entry: Entry) -> Path:
    """Keep raw files under the same year layout GDELT itself uses."""
    bucket = "master" if entry.period is None else entry.period[:4]
    return root / "raw" / entry.dataset / bucket / entry.name


def run(
    entries: List[Entry],
    dataset: Dataset,
    root: Path,
    *,
    log: Logger,
    sink=None,
    cancel: Optional[Event] = None,
    batch_size: int = 250_000,
    start: Optional[int] = None,
    end: Optional[int] = None,
    skip_existing: bool = True,
) -> Result:
    """Download and convert every entry. `sink` is the optional TUI handle."""
    result = Result()
    emit = sink.log if sink is not None else log

    if sink is not None:
        sink.begin(len(entries))

    for index, entry in enumerate(entries):
        if cancel is not None and cancel.is_set():
            emit("cancelled")
            break

        target = raw_path(root, entry)
        name = entry.name

        if skip_existing and target.exists():
            result.skipped += 1
            if sink is not None:
                sink.item(index, name, 0, 0, "skipped")
            continue

        try:
            if sink is not None:
                sink.item(index, name, 0, entry.size, "running")
                sink.status("downloading")

            def progress(done: int, total: int, i=index, n=name) -> None:
                if sink is not None:
                    sink.item(i, n, done, total, "running")

            written = download(
                entry.url, target, expected=entry.md5, progress=progress
            )
            result.downloaded += 1
            emit(f"downloaded {name} ({written / 1e6:.1f}MB, md5 ok)")

            if sink is not None:
                sink.status("converting")
                sink.item(index, name, written, written, "converting")

            rows, invalid = convert(
                target,
                dataset,
                root / "parquet",
                period=entry.period,
                batch_size=batch_size,
                start=start,
                end=end,
            )
            result.rows += rows
            result.invalid += invalid
            emit(f"converted {name} ({rows:,} rows)")
            if sink is not None:
                sink.item(index, name, written, written, "done")

        except Exception as error:  # noqa: BLE001 - one bad file must not stop the run
            result.failed += 1
            message = f"{type(error).__name__}: {error}"
            result.failures.append(f"{name}: {message}")
            emit(f"failed {name}: {message}")
            if sink is not None:
                sink.item(index, name, 0, 0, "failed")

    if sink is not None:
        # Status before finish, or the UI exits before it can draw the summary.
        sink.status(result.summary())
        sink.finish()
    return result

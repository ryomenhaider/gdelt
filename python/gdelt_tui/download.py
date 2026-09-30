"""Fetching files, with retries and MD5 verification."""

from __future__ import annotations

import hashlib
import time
from pathlib import Path
from typing import Callable, Optional
from urllib.request import Request, urlopen

USER_AGENT = "gdelt-tui/0.1.0 (+https://github.com/ryomenhaider/gdelt)"
CHUNK = 1 << 20

Progress = Callable[[int, int], None]


def request(url: str, timeout: int = 120):
    return urlopen(Request(url, headers={"User-Agent": USER_AGENT}), timeout=timeout)


def md5sum(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as handle:
        while chunk := handle.read(CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


def download(
    url: str,
    destination: Path,
    *,
    expected: Optional[str] = None,
    retries: int = 3,
    progress: Optional[Progress] = None,
) -> int:
    """Download to `destination` atomically, verifying MD5 when one is given.

    Returns the number of bytes written. Raises on a bad checksum or on the
    last failed attempt, so callers can treat any exception as "not downloaded".
    """
    if destination.exists():
        return destination.stat().st_size

    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(destination.name + ".part")
    last_error: Optional[Exception] = None

    for attempt in range(1, retries + 1):
        try:
            with request(url) as response:
                # Prefer the real size; the index only carries a rounded value.
                total = response.headers.get("Content-Length")
                total = int(total) if total else 0
                downloaded = 0
                last_report = -1

                with temporary.open("wb") as handle:
                    while chunk := response.read(CHUNK):
                        handle.write(chunk)
                        downloaded += len(chunk)
                        if progress is not None and total:
                            percent = downloaded * 100 // total
                            if percent != last_report:
                                last_report = percent
                                progress(downloaded, total)

            if expected and md5sum(temporary) != expected.lower():
                raise ValueError("md5 mismatch")

            temporary.replace(destination)
            if progress is not None:
                progress(downloaded, downloaded)
            return downloaded

        except Exception as error:  # noqa: BLE001 - retried below
            last_error = error
            temporary.unlink(missing_ok=True)
            if attempt < retries:
                time.sleep(attempt * 2)

    raise last_error if last_error else RuntimeError(f"failed to download {url}")

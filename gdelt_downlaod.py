from __future__ import annotations

import argparse
import hashlib
import re
import sys
import time
from datetime import date, timedelta
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

BASE_URL = "https://data.gdeltproject.org/events/"
INDEX_URL = BASE_URL

HISTORICAL_FILE = "GDELT.MASTERREDUCEDV2.1979-2013.zip"

DAILY_PATTERN = re.compile(r"\b(\d{8})\.export\.CSV\.zip\b")

MD5_PATTERN = re.compile(r"([a-fA-F0-9]{32})\s+\*?(\S+)")


def request(url: str, timeout: int = 120):
    req = Request(
        url,
        headers={"User-Agent": "Mozilla/5.0"},
    )
    return urlopen(req, timeout=timeout)


def download(
    url: str,
    destination: Path,
    retries: int = 3,
) -> bool:

    if destination.exists():
        print(f"[SKIP] {destination}")
        return True

    destination.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    for attempt in range(1, retries + 1):
        temporary = destination.with_suffix(destination.suffix + ".part")

        try:
            print(f"[DOWNLOAD] {url}")

            with request(url) as response:
                total = response.headers.get("Content-Length")

                total = int(total) if total else None

                downloaded = 0

                with temporary.open("wb") as file:
                    while True:
                        chunk = response.read(1024 * 1024)

                        if not chunk:
                            break

                        file.write(chunk)
                        downloaded += len(chunk)

                        if total:
                            percent = downloaded / total * 100

                            print(
                                f"\r{percent:6.2f}%",
                                end="",
                                flush=True,
                            )

            print()

            temporary.replace(destination)

            return True

        except (
            HTTPError,
            URLError,
            TimeoutError,
            OSError,
        ) as error:
            print(f"\n[ERROR] attempt {attempt}/{retries}: {error}")

            temporary.unlink(missing_ok=True)

            if attempt < retries:
                time.sleep(attempt * 2)

    return False


def md5(path: Path) -> str:

    digest = hashlib.md5()

    with path.open("rb") as file:
        while chunk := file.read(1024 * 1024):
            digest.update(chunk)

    return digest.hexdigest()


def get_daily_files():

    print("[INDEX] Reading GDELT index...")

    with request(INDEX_URL) as response:
        text = response.read().decode(
            "utf-8",
            errors="replace",
        )

    files = {}

    for match in DAILY_PATTERN.finditer(text):
        date_string = match.group(1)

        try:
            file_date = date.fromisoformat(date_string)

        except ValueError:
            continue

        filename = f"{date_string}.export.CSV.zip"

        files[file_date] = filename

    print(f"[INDEX] Found {len(files):,} daily files")

    if files:
        print(f"[INDEX] Range: {min(files)} -> {max(files)}")

    return files


def get_checksums():

    checksums = {}

    try:
        with request(BASE_URL + "md5sums") as response:
            text = response.read().decode(
                "utf-8",
                errors="replace",
            )

        for line in text.splitlines():
            match = MD5_PATTERN.search(line)

            if match:
                checksum = match.group(1).lower()

                filename = match.group(2)

                checksums[filename] = checksum

    except Exception as error:
        print(f"[WARNING] Could not load checksums: {error}")

    return checksums


def download_historical(output: Path):

    destination = output / "historical" / HISTORICAL_FILE

    return download(
        BASE_URL + HISTORICAL_FILE,
        destination,
    )


def download_daily(
    start: date,
    end: date,
    output: Path,
):

    available = get_daily_files()
    checksums = get_checksums()

    if not available:
        print("[ERROR] No daily files were found in the GDELT index.")

        return False

    current = start

    downloaded = 0
    skipped = 0
    missing = 0
    failed = 0

    while current <= end:
        filename = available.get(current)

        if filename is None:
            missing += 1

        else:
            destination = output / str(current.year) / filename

            if destination.exists():
                print(f"[SKIP] {filename}")

                skipped += 1

            else:
                success = download(
                    BASE_URL + filename,
                    destination,
                )

                if not success:
                    failed += 1

                else:
                    downloaded += 1

                    expected = checksums.get(filename)

                    if expected:
                        actual = md5(destination)

                        if actual != expected:
                            print(f"[CHECKSUM FAILED] {filename}")

                            destination.unlink(missing_ok=True)

                            failed += 1
                            downloaded -= 1

                        else:
                            print(f"[VERIFIED] {filename}")

        current += timedelta(days=1)

    print()
    print("========== SUMMARY ==========")
    print(f"Downloaded : {downloaded}")
    print(f"Skipped    : {skipped}")
    print(f"Missing    : {missing}")
    print(f"Failed     : {failed}")

    return failed == 0


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--start",
        type=date.fromisoformat,
        default=date(2000, 1, 1),
    )

    parser.add_argument(
        "--end",
        type=date.fromisoformat,
        default=date.today(),
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=Path("data/gdelt/events/raw"),
    )

    parser.add_argument(
        "--historical-only",
        action="store_true",
    )

    args = parser.parse_args()

    if args.start > args.end:
        print(
            "ERROR: start must be before end",
            file=sys.stderr,
        )

        sys.exit(1)

    args.output.mkdir(
        parents=True,
        exist_ok=True,
    )

    if args.start <= date(2013, 3, 31):
        print("\n========== HISTORICAL ==========\n")

        if not download_historical(args.output):
            sys.exit(1)

    if args.historical_only:
        return

    daily_start = max(
        args.start,
        date(2013, 4, 1),
    )

    if daily_start <= args.end:
        print("\n========== DAILY ==========\n")

        success = download_daily(
            daily_start,
            args.end,
            args.output,
        )

        if not success:
            sys.exit(1)


if __name__ == "__main__":
    main()

"""Terminal UI and Parquet downloader for the GDELT Global Database of Events."""

from .convert import convert
from .datasets import BY_KEY, DATASETS, Dataset, parse_day
from .download import download
from .index import Entry, fetch_index, parse_index, select

__version__ = "0.1.0"

__all__ = [
    "BY_KEY",
    "DATASETS",
    "Dataset",
    "Entry",
    "convert",
    "download",
    "fetch_index",
    "parse_day",
    "parse_index",
    "select",
]

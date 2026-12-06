import json
from pathlib import Path

import duckdb
import polars as pl

from setup_table import GOLD_SQL, get_catalog, reset_warehouse

# Data quality gates: a file that breaks any of these must not be committed.
MAX_REJECT_RATE = 0.01             # rejected rows / raw rows in the file
MAX_NEGATIVE_DURATION_RATE = 0.005 # rides with ended_at < started_at / good rows in the file
MIN_ROWS = 1_000                   # good rows in the file

# Table property on bronze.trips that records which incoming files are already loaded (a JSON list).
PROCESSED_PROPERTY = "pipeline.processed_files"


class DataQualityError(Exception):
    """Raised when an incoming file fails one or more data quality gates."""


def run(incoming_dir: str = "data/incoming", warehouse_dir: str = "warehouse") -> dict:
    """Load every not-yet-processed file in `incoming_dir` into bronze, then refresh gold.

    Returns {"processed": [file names loaded this run], "skipped": [file names already loaded]}.
    See README.md for the full requirements. The tests call this function directly.
    """
    catalog = get_catalog(warehouse_dir)
    # your code here
    raise NotImplementedError


def main():
    if not Path("warehouse/catalog.db").exists():
        reset_warehouse()
    print(run())


if __name__ == "__main__":
    main()

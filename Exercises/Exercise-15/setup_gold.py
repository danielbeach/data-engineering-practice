"""Builds the starting point for Exercise 15: the gold Iceberg tables from Exercise 14.

Provided for you, and run automatically by `docker-compose up run` and the tests.
It rebuilds the tables from data/gold/*.parquet every time.
"""
import shutil
from pathlib import Path

import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError

GOLD_TABLES = ["daily_station_metrics", "top_routes", "daily_rides_rolling"]


def get_catalog(warehouse_dir: str = "warehouse") -> SqlCatalog:
    """Open (or create) the local Iceberg catalog at <warehouse_dir>/catalog.db."""
    warehouse = Path(warehouse_dir).resolve()
    warehouse.mkdir(parents=True, exist_ok=True)
    return SqlCatalog("lakehouse", uri=f"sqlite:///{warehouse / 'catalog.db'}", warehouse=warehouse.as_uri())


def build_gold_tables(gold_dir: str = "data/gold", warehouse_dir: str = "warehouse") -> None:
    catalog = get_catalog(warehouse_dir)
    catalog.create_namespace_if_not_exists("gold")
    for name in GOLD_TABLES:
        try:
            catalog.drop_table(f"gold.{name}")
        except NoSuchTableError:
            pass
        # Remove old metadata files too: engines without a catalog (like ClickHouse's
        # IcebergLocal) pick the newest metadata file they find in the folder.
        shutil.rmtree(Path(warehouse_dir) / "gold" / name, ignore_errors=True)
        data = pq.read_table(Path(gold_dir) / f"{name}.parquet")
        catalog.create_table(f"gold.{name}", schema=data.schema).append(data)


if __name__ == "__main__":
    build_gold_tables()
    print("built gold tables")

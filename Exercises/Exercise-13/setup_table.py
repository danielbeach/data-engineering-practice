"""Builds the starting point for Exercise 13: the `bronze.trips` Iceberg table from Exercise 12.

Provided for you, and run automatically by `docker-compose up run` before main.py.
It drops and rebuilds the table every time, so you can rerun your corrections from a clean slate.
(If you haven't finished Exercise 12 yet, this file is a spoiler for it.)
"""
import re
from pathlib import Path

import polars as pl
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import MonthTransform
from pyiceberg.types import DoubleType, NestedField, StringType, TimestampType, TimestamptzType

SCHEMA = Schema(
    NestedField(1, "ride_id", StringType(), required=True),
    NestedField(2, "rideable_type", StringType()),
    NestedField(3, "started_at", TimestampType(), required=True),
    NestedField(4, "ended_at", TimestampType(), required=True),
    NestedField(5, "start_station_name", StringType()),
    NestedField(6, "start_station_id", StringType()),
    NestedField(7, "end_station_name", StringType()),
    NestedField(8, "end_station_id", StringType()),
    NestedField(9, "start_lat", DoubleType()),
    NestedField(10, "start_lng", DoubleType()),
    NestedField(11, "end_lat", DoubleType()),
    NestedField(12, "end_lng", DoubleType()),
    NestedField(13, "member_casual", StringType()),
    NestedField(14, "source_file", StringType()),
    NestedField(15, "ingested_at", TimestamptzType()),
    identifier_field_ids=[1],
)
SPEC = PartitionSpec(PartitionField(source_id=3, field_id=1000, transform=MonthTransform(), name="started_at_month"))


def get_catalog(warehouse_dir: str = "warehouse") -> SqlCatalog:
    """Open (or create) the local Iceberg catalog at <warehouse_dir>/catalog.db."""
    warehouse = Path(warehouse_dir).resolve()
    warehouse.mkdir(parents=True, exist_ok=True)
    return SqlCatalog("lakehouse", uri=f"sqlite:///{warehouse / 'catalog.db'}", warehouse=warehouse.as_uri())


def _month_folders(bronze_dir):
    def key(p):
        m = re.search(r"year=(\d+)/month=(\d+)", p.as_posix())
        return int(m.group(1)), int(m.group(2))
    return sorted((p for p in Path(bronze_dir).glob("year=*/month=*") if p.is_dir()), key=key)


def build_bronze_table(bronze_dir: str = "data/bronze/trips", warehouse_dir: str = "warehouse"):
    catalog = get_catalog(warehouse_dir)
    catalog.create_namespace_if_not_exists("bronze")
    try:
        catalog.drop_table("bronze.trips")
    except NoSuchTableError:
        pass
    table = catalog.create_table("bronze.trips", schema=SCHEMA, partition_spec=SPEC)
    arrow_schema = table.schema().as_arrow()
    for folder in _month_folders(bronze_dir):
        df = pl.read_parquet(sorted(folder.glob("*.parquet"))).select(arrow_schema.names)
        label = folder.relative_to(bronze_dir).as_posix()
        table.append(df.to_arrow().cast(arrow_schema), snapshot_properties={"bronze.partition": label})
    return table


if __name__ == "__main__":
    t = build_bronze_table()
    print(f"built {t.name()} with {len(t.snapshots())} snapshots")

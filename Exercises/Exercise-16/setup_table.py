"""Builds the starting point for Exercise 16: `bronze.trips` and `gold.daily_station_metrics`
for January to March 2024.

Provided for you. Run it with `docker-compose run run python3 setup_table.py` to reset the
warehouse to the starting point. (It is a spoiler for Exercises 12 and 14.)
"""
import re
import shutil
from pathlib import Path

import duckdb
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


# The gold model from Exercise 14, plus a ride_month column to partition by.
# Format it with source= a table, view or subquery that has bronze.trips' columns.
GOLD_SQL = """
SELECT
    CAST(date_trunc('month', started_at) AS DATE) AS ride_month,
    CAST(started_at AS DATE) AS ride_date,
    trim(start_station_name) AS start_station_name,
    count(*) AS rides,
    round(avg(date_diff('second', started_at, ended_at)) / 60.0, 2) AS avg_duration_minutes,
    count(*) FILTER (WHERE member_casual = 'member') AS member_rides
FROM {source}
WHERE date_diff('second', started_at, ended_at) BETWEEN 60 AND 86400
  AND NULLIF(trim(start_station_name), '') IS NOT NULL
GROUP BY ALL
ORDER BY ride_date, start_station_name
"""


def build_gold_table(warehouse_dir: str = "warehouse"):
    """Full rebuild of gold.daily_station_metrics, partitioned by ride_month (identity)."""
    catalog = get_catalog(warehouse_dir)
    bronze = catalog.load_table("bronze.trips")
    con = duckdb.connect()
    con.sql("LOAD iceberg")
    data = con.sql(GOLD_SQL.format(source=f"iceberg_scan('{bronze.metadata_location}')")).to_arrow_table()
    catalog.create_namespace_if_not_exists("gold")
    try:
        catalog.drop_table("gold.daily_station_metrics")
    except NoSuchTableError:
        pass
    table = catalog.create_table("gold.daily_station_metrics", schema=data.schema)
    with table.update_spec() as spec:
        spec.add_identity("ride_month")
    table.append(data)
    return table


def reset_warehouse(bronze_dir: str = "data/bronze/trips", warehouse_dir: str = "warehouse"):
    shutil.rmtree(warehouse_dir, ignore_errors=True)
    build_bronze_table(bronze_dir, warehouse_dir)
    build_gold_table(warehouse_dir)


if __name__ == "__main__":
    reset_warehouse()
    print("warehouse reset: bronze.trips and gold.daily_station_metrics for 2024-01 to 2024-03")

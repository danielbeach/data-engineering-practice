from pathlib import Path

import duckdb

from setup_table import get_catalog

SQL_DIR = Path(__file__).resolve().parent / "sql"

# Iceberg table name -> SQL file that builds it, in the order they must run.
MODELS = {
    "silver.trips": "silver_trips.sql",
    "gold.daily_station_metrics": "gold_daily_station_metrics.sql",
    "gold.top_routes": "gold_top_routes.sql",
    "gold.daily_rides_rolling": "gold_daily_rides_rolling.sql",
}


def run(warehouse_dir: str = "warehouse") -> None:
    """Build the silver and gold Iceberg tables from `bronze.trips` using DuckDB SQL.

    See README.md for the spec of each model.
    The tests call this function directly, so keep this signature.
    """
    catalog = get_catalog(warehouse_dir)
    con = duckdb.connect()
    con.sql("LOAD iceberg")
    # your code here
    raise NotImplementedError


def main():
    run()


if __name__ == "__main__":
    main()

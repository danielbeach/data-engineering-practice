from pathlib import Path

import polars as pl
from pyiceberg.catalog.sql import SqlCatalog


def get_catalog(warehouse_dir: str = "warehouse") -> SqlCatalog:
    """Open (or create) the local Iceberg catalog. Provided for you: don't change it.

    The catalog itself is a SQLite file at <warehouse_dir>/catalog.db.
    Table data and metadata files are written under <warehouse_dir>.
    """
    warehouse = Path(warehouse_dir).resolve()
    warehouse.mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "lakehouse",
        uri=f"sqlite:///{warehouse / 'catalog.db'}",
        warehouse=warehouse.as_uri(),
    )


def run(bronze_dir: str = "data/bronze/trips", warehouse_dir: str = "warehouse") -> None:
    """Load the bronze Parquet partitions into the Iceberg table `bronze.trips`.

    See README.md for the required schema, partitioning and snapshot rules.
    The tests call this function directly, so keep this signature.
    """
    catalog = get_catalog(warehouse_dir)
    # your code here
    raise NotImplementedError


def main():
    run()


if __name__ == "__main__":
    main()

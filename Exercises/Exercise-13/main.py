import polars as pl

from setup_table import get_catalog


def run(warehouse_dir: str = "warehouse", corrections_dir: str = "data/corrections") -> dict:
    """Apply the corrections in `corrections_dir` to the Iceberg table `bronze.trips`.

    See README.md for the steps and the dict this function must return.
    The tests call this function directly, so keep this signature.
    """
    table = get_catalog(warehouse_dir).load_table("bronze.trips")
    # your code here
    raise NotImplementedError


def main():
    print(run())


if __name__ == "__main__":
    main()

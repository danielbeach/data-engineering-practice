import polars as pl


def run(raw_dir: str = "data/raw", output_dir: str = "output") -> None:
    """Ingest every raw CSV in `raw_dir` into the bronze layer under `output_dir`.

    See README.md for the required output layout, schema and rules.
    The tests call this function directly, so keep this signature.
    """
    # your code here
    raise NotImplementedError


def main():
    run()


if __name__ == "__main__":
    main()

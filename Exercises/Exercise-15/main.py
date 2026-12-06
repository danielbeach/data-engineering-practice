import os
from datetime import date

import clickhouse_connect

# Where ClickHouse sees the Iceberg warehouse (docker-compose mounts ./warehouse here).
WAREHOUSE = "/app/warehouse"


def get_client():
    """Connect to the ClickHouse server started by docker-compose. Provided for you."""
    return clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "localhost"),
        username="lakehouse",
        password="lakehouse",
    )


def run(client) -> None:
    """Create the `lake` and `serving` databases in ClickHouse and load the serving tables.

    See README.md for the tables you need to create.
    The tests call this function directly, so keep this signature.
    """
    # your code here
    raise NotImplementedError


def station_daily_rides(client, station: str, start: date, end: date) -> list[tuple[date, int]]:
    """Rides per day for one start station between `start` and `end` (inclusive), oldest first."""
    # your code here
    raise NotImplementedError


def top_stations(client, month: date, n: int = 5) -> list[tuple[str, int]]:
    """The `n` start stations with the most rides in the month starting on `month`."""
    # your code here
    raise NotImplementedError


def main():
    client = get_client()
    run(client)
    print(top_stations(client, date(2024, 1, 1)))


if __name__ == "__main__":
    main()

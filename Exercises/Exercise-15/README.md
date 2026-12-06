## Exercise 15 - Lakehouse Track, Part 5: A Serving Layer with ClickHouse

Your gold tables are in Iceberg, which is great for storage, history and sharing data between
engines. But when a dashboard fires hundreds of small queries a second ("rides at this station this
week"), you usually want a dedicated, always-on analytical database in front of the lake.
**ClickHouse** is one of the most popular choices.

In this exercise you'll do both:
- query the gold Iceberg tables **in place** from ClickHouse, with no copy (the `lake` database), and
- build a **serving layer** of native ClickHouse tables designed for the queries the dashboard
  actually runs (the `serving` database).

| Exercise | Layer | Tools |
|---|---|---|
| 11 | Raw CSV → bronze Parquet | Polars |
| 12 | Bronze → Iceberg tables | PyIceberg + Polars |
| 13 | Upserts, deletes, schema evolution, time travel | PyIceberg + Polars |
| 14 | Silver and gold models | DuckDB |
| **15** | **Serving layer** | **ClickHouse** |
| 16 | Capstone: incremental, idempotent pipeline | All of the above |

#### Setup
1. Change directories at the command line
   to be inside the `Exercise-15` folder `cd Exercises/Exercise-15`

2. Run `docker build --tag=exercise-15 .` to build the `Docker` image.

3. Your code goes in `main.py`.

4. To run your pipeline, run `docker-compose up run` from inside the `Exercises/Exercise-15` directory.
   This starts a ClickHouse server, runs `setup_gold.py` (which rebuilds the three gold Iceberg tables
   from Exercise 14 in `./warehouse`), and then runs your `main.py`.

5. To check your work, run `docker-compose up test`. Do not edit the tests; make your code pass them.

6. When you're done, run `docker-compose down` to stop ClickHouse.

While ClickHouse is running you can also explore it in your browser at
`http://localhost:8123/play` (user `lakehouse`, password `lakehouse`).

#### How the containers share the lake
docker-compose mounts `./warehouse` into the ClickHouse container at `/app/warehouse`, the same path
the Python container uses, so the absolute file paths written in the Iceberg metadata resolve in
both containers. In production this would be an object store like S3, and ClickHouse would
read the same files from there.

#### Problem Statement
Implement the three functions in `main.py`. Use the provided `get_client()` to connect.

**`run(client)`** creates everything below. It must be idempotent: running it twice gives the same
result (dropping and recreating both databases is fine).

1. **`lake` database: query Iceberg in place.** Create `lake.daily_station_metrics`, `lake.top_routes`
   and `lake.daily_rides_rolling` with the `IcebergLocal` table engine, each pointing at its gold
   table folder under `/app/warehouse/gold/`. No data is copied: every query reads the Iceberg files.

2. **`serving.daily_station_metrics`: a native table designed for the dashboard.** Create a
   `MergeTree` table with the same five columns as the gold table, then load it from
   `lake.daily_station_metrics` with `INSERT ... SELECT`.
   - The dashboard always filters by station first and then by a date range, so
     `ORDER BY (start_station_name, ride_date)`.
   - `PARTITION BY toYYYYMM(ride_date)`.
   - Use tight, **non-nullable** types: `Date` for `ride_date`, a (`LowCardinality`) `String` for the
     station, unsigned integers for counts. Iceberg columns arrive as `Nullable`, so you will
     need to define the columns yourself rather than copying the lake table's structure.

3. **`serving.station_monthly_rides`: a pre-aggregate maintained by ClickHouse.** Create a
   `SummingMergeTree` table with columns `start_station_name`, `ride_month` (`Date`, first of the month)
   and `rides`, ordered by `(start_station_name, ride_month)`. Then create a materialized view called
   `serving.station_monthly_rides_mv` that feeds it from every insert into
   `serving.daily_station_metrics`. Think about the order in which you create the view and load the data.

**`station_daily_rides(client, station, start, end)`** returns `[(ride_date, rides), ...]` for one
start station between two dates (inclusive), oldest first, read from `serving.daily_station_metrics`.
Use query parameters. Don't build SQL with f-strings from user input.

**`top_stations(client, month, n=5)`** returns `[(start_station_name, rides), ...]` for the `n` stations
with the most rides in that month, read from `serving.station_monthly_rides`, ordered by rides
descending, then station name. Careful: `SummingMergeTree` merges rows in the background, *eventually*.
Your query must be correct even before that happens.

Note: Your code should be encapsulated inside functions.

#### Questions to think about
- Run the same `top_stations`-style query against `lake.daily_station_metrics` and against your serving
  tables. Which is faster, and why? When is querying the lake directly good enough?
- Why does `ORDER BY (start_station_name, ride_date)` make `station_daily_rides` fast? What would
  happen with `ORDER BY ride_date` instead?
- What happens to `serving` when the gold Iceberg table changes? Who is responsible for keeping
  them in sync? (Exercise 16.)
- Why can't you trust `SELECT rides FROM serving.station_monthly_rides` without aggregating?

Extra Credit:
1. Time both versions of a query with `client.query(...).summary` or the `system.query_log` table,
   and write the results to `benchmark.md`.
2. Add a projection to `serving.daily_station_metrics` that speeds up queries filtering only by date.
3. Load `gold.top_routes` and `gold.daily_rides_rolling` into serving tables as well, and pick
   an `ORDER BY` for each based on how you'd expect them to be queried.

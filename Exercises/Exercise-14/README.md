## Exercise 14 - Lakehouse Track, Part 4: Silver and Gold Models with DuckDB

One of the big ideas of the lakehouse is that storage and compute are separate. Your Iceberg tables
are just files plus metadata, so *any* engine that speaks Iceberg can read them. So far you've
used Polars and PyIceberg. Now you'll use **DuckDB**, an in-process analytical SQL engine, to read
`bronze.trips` straight from its Iceberg metadata and build the next two layers of the medallion
architecture:

- **silver**: cleaned, conformed, one row per ride, with useful derived columns and a validity flag.
- **gold**: business-level aggregates that dashboards and analysts actually query.

| Exercise | Layer | Tools |
|---|---|---|
| 11 | Raw CSV → bronze Parquet | Polars |
| 12 | Bronze → Iceberg tables | PyIceberg + Polars |
| 13 | Upserts, deletes, schema evolution, time travel | PyIceberg + Polars |
| **14** | **Silver and gold models** | **DuckDB** |
| 15 | Serving layer | ClickHouse |
| 16 | Capstone: incremental, idempotent pipeline | All of the above |

#### Setup
1. Change directories at the command line
   to be inside the `Exercise-14` folder `cd Exercises/Exercise-14`

2. Run `docker build --tag=exercise-14 .` to build the `Docker` image. (The DuckDB `iceberg`
   extension is installed into the image at build time.)

3. Your code goes in `main.py` and in the four `.sql` files in the `sql/` folder.

4. To run your pipeline, run `docker-compose up run` from inside the `Exercises/Exercise-14` directory.
   This first runs `setup_table.py`, which rebuilds `bronze.trips` (44,900 rides) in `./warehouse`,
   and then runs your `main.py`.

5. To check your work, run `docker-compose up test`. Do not edit the tests; make your code pass them.

#### Problem Statement
Implement `run(warehouse_dir)` in `main.py`, and write one SQL model per file in `sql/`.

**How the pieces fit together**
1. Load `bronze.trips` from the catalog and expose it to DuckDB as a view called `bronze_trips` using
   DuckDB's `iceberg_scan()` on the table's `metadata_location`.
2. Run each SQL file in the order given by `MODELS` in `main.py`. Each file is a single `SELECT`.
   Materialize each result in DuckDB under the model's name with the `.` replaced by `_`
   (`silver.trips` → `silver_trips`), so later models can select from earlier ones.
3. Write every model back to the catalog as an Iceberg table with the name given in `MODELS`
   (namespaces `silver` and `gold`). Each run is a full rebuild: replace the tables if they already exist.
   Hint: DuckDB results can be turned into Arrow tables, and PyIceberg can create a table from an
   Arrow schema.

**`sql/silver_trips.sql` → `silver.trips`** (every bronze ride, one row each). Columns, in order:

| column | type | definition |
|---|---|---|
| `ride_id`, `rideable_type`, `started_at`, `ended_at` | as in bronze | |
| `ride_date` | `DATE` | date part of `started_at` |
| `duration_seconds` | `BIGINT` | seconds from `started_at` to `ended_at` |
| `start_station_name` | `VARCHAR` | trimmed; empty strings become `NULL` |
| `start_station_id` | as in bronze | |
| `end_station_name` | `VARCHAR` | trimmed; empty strings become `NULL` |
| `end_station_id`, `start_lat`, `start_lng`, `end_lat`, `end_lng`, `member_casual` | as in bronze | |
| `is_valid` | `BOOLEAN` | `true` when `duration_seconds` is between 60 and 86,400 inclusive |

Silver *flags* bad rides. It doesn't drop them.

**`sql/gold_daily_station_metrics.sql` → `gold.daily_station_metrics`**: one row per
`ride_date` + `start_station_name`, valid rides with a start station only.
Columns: `ride_date`, `start_station_name`, `rides` (count), `avg_duration_minutes`
(average duration in minutes, rounded to 2 decimals), `member_rides` (rides where `member_casual = 'member'`).

**`sql/gold_top_routes.sql` → `gold.top_routes`**: the 10 most popular routes per month, valid
rides with both a start and an end station only. Columns: `ride_month` (`DATE`, first day of the month),
`start_station_name`, `end_station_name`, `rides`, `route_rank` (1 to 10). Break ties by
`start_station_name` and then `end_station_name`, alphabetically, so the ranking is deterministic.

**`sql/gold_daily_rides_rolling.sql` → `gold.daily_rides_rolling`**: one row per `ride_date` +
`member_casual`, valid rides only. Columns: `ride_date`, `member_casual`, `rides`, and `rides_7d`:
the total rides for that rider type over the 7 days ending on `ride_date` (inclusive).
Use a window function. All count columns must be `BIGINT`. Watch out: DuckDB's `sum()` of a
`BIGINT` returns a 128-bit integer.

Note: Keep your Python thin. Transformation logic belongs in the SQL files.

#### Questions to think about
- `iceberg_scan` reads one specific metadata file. What happens to your DuckDB view if someone
  commits to `bronze.trips` after you created it? How would a real catalog integration differ?
- Why does silver flag invalid rides instead of filtering them out?
- `rides_7d` uses a `RANGE` window frame on a date. What would go wrong with `ROWS BETWEEN 6 PRECEDING`
  if a rider type had no rides on some day?

Extra Credit:
1. Add a `gold.station_member_share` model: for each station and month, the share of rides by members,
   only for stations with at least 50 rides that month.
2. Use DuckDB's `EXPLAIN ANALYZE` on one of your gold queries and find where the time goes.
3. Write a tiny data test in SQL for each gold model (e.g. "no duplicate keys", "rides_7d >= rides")
   and run them after the build.

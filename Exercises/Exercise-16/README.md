## Exercise 16 - Lakehouse Track, Part 6 (Capstone): An Incremental, Idempotent Pipeline

Everything so far has been a one-off: build a layer, check it, rebuild it from scratch. Real
pipelines run on a schedule, forever. New files land every month, jobs get retried, someone reruns
yesterday's job by accident, and occasionally an upstream system sends you garbage. A production
pipeline has to handle all of that without corrupting the tables people depend on.

In this capstone you'll write that pipeline. It takes new monthly files from Divvy, loads them into
`bronze.trips` incrementally, refreshes only the affected part of `gold.daily_station_metrics`, and
refuses to commit data that fails quality checks.

| Exercise | Layer | Tools |
|---|---|---|
| 11 | Raw CSV → bronze Parquet | Polars |
| 12 | Bronze → Iceberg tables | PyIceberg + Polars |
| 13 | Upserts, deletes, schema evolution, time travel | PyIceberg + Polars |
| 14 | Silver and gold models | DuckDB |
| 15 | Serving layer | ClickHouse |
| **16** | **Capstone: incremental, idempotent pipeline** | **All of the above** |

#### Setup
1. Change directories at the command line
   to be inside the `Exercise-16` folder `cd Exercises/Exercise-16`

2. Run `docker build --tag=exercise-16 .` to build the `Docker` image.

3. Your code goes in `main.py`.

4. To run your pipeline, run `docker-compose up run`. The first time, `main()` builds the starting
   warehouse in `./warehouse`: `bronze.trips` and `gold.daily_station_metrics` for January to March 2024
   (see `setup_table.py`). Unlike earlier exercises, **the warehouse is kept between runs**, so you
   can watch the pipeline behave incrementally. To start over, delete the `warehouse` folder or run
   `docker-compose run run python3 setup_table.py`.

5. To check your work, run `docker-compose up test`. Do not edit the tests; make your code pass them.

#### The Data
- `data/incoming/` is the landing folder. It holds the April and May 2024 exports. As with every
  real feed, assume nothing: check them.
- `gold.daily_station_metrics` is the daily station model from Exercise 14, with an extra
  `ride_month` column. The table is partitioned by `ride_month`.
  `setup_table.GOLD_SQL` holds the SQL for it. Reuse it.

#### Problem Statement
Implement `run(incoming_dir, warehouse_dir)` in `main.py`. Process the `.csv` files in `incoming_dir`
in name order. For each file:

1. **Skip it if it's already loaded.** Keep track of loaded files in the `bronze.trips` table property
   `pipeline.processed_files` (a JSON list of file names). This is your high-water mark, and it lives
   *in the table*, not in a separate file that can drift out of sync.

2. **Parse it** the way you did in Exercise 11: enforce the bronze schema, count the rows that have a
   missing `ride_id` or an unparseable `started_at`/`ended_at` (format `YYYY-MM-DD HH:MM:SS`) as
   *rejects*, and set `source_file` and `ingested_at`.

3. **Run the data quality gates** on the file, *before* anything is written:
   - reject rate (rejected rows / raw rows) must be ≤ `MAX_REJECT_RATE` (1%)
   - negative-duration rate (good rows with `ended_at < started_at` / good rows) must be
     ≤ `MAX_NEGATIVE_DURATION_RATE` (0.5%)
   - good rows must be ≥ `MIN_ROWS`

   If any gate fails, raise `DataQualityError` with a message that names the file and **every** failed
   check, using the names `reject_rate`, `negative_duration_rate` and `row_count`
   (e.g. `202405-divvy-tripdata.csv: reject_rate=0.0300 > 0.01; negative_duration_rate=...`).
   Nothing from that file may be committed, and no later files are processed.

4. **Deduplicate against the table.** Upstream systems re-send rows. Drop rows whose `ride_id` is already
   in `bronze.trips` (and duplicates within the file). Hint: you don't need to read the whole table
   to do this. Look at `scan(row_filter=...)`.

5. **Commit atomically.** Append the new rows *and* update `pipeline.processed_files` in a **single**
   Iceberg transaction, so it's impossible to end up with the data loaded but not recorded, or recorded
   but not loaded. Set the snapshot summary property `pipeline.source_file` to the file name.

6. **Refresh gold incrementally.** Recompute `gold.daily_station_metrics` with DuckDB, but *only* for the
   months that received new rows, and replace exactly those partitions (look at
   `dynamic_partition_overwrite`). Other months' data files must not be touched.

`run` returns `{"processed": [...files loaded this run], "skipped": [...files already loaded]}`.

With the provided data, a correct pipeline loads April (14,970 new rides), then stops at May with a
`DataQualityError`. Running it again skips April, still refuses May, and changes nothing.

Note: Your code should be encapsulated inside functions. Small, testable functions (parse, check,
dedupe, commit, refresh) will make this much easier.

#### Questions to think about
- Your job crashes right after the bronze commit, before gold is refreshed. What state are the tables
  in? What happens on the next run? How would you make gold catch up?
- Why store the high-water mark as a table property instead of in a separate state file or database?
- May failed the gates. What should happen operationally? Who gets alerted, and how does a fixed file
  get loaded later?
- Your gold refresh rewrites a whole month. What would it take to make it even more incremental, and is
  it worth it?
- How would this pipeline change if two copies of it could run at the same time? (Look up Iceberg's
  optimistic concurrency and commit retries.)

Extra Credit:
1. **Rollback.** Load a deliberately bad file with the gates turned off, then use
   `manage_snapshots().rollback_to_snapshot(...)` on both tables to undo it. Can you also undo the
   processed-files property?
2. Write each file's rejected rows to an Iceberg table `bronze.trips_rejects` in the same transaction
   pattern, so they can be investigated.
3. After gold is refreshed, push the changed months to the ClickHouse serving layer from Exercise 15
   (delete and reload only those months).
4. Add a gate of your own, e.g. "row count within ±50% of the previous month", and a test for it.

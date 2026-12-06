## Exercise 11 - Lakehouse Track, Part 1: Bronze Ingest with Polars

This is the first exercise in the **Lakehouse Track**. Over the next few exercises you will build
one pipeline, step by step, using Polars, Apache Iceberg, DuckDB and ClickHouse:

| Exercise | Layer | Tools |
|---|---|---|
| **11** | **Raw CSV → bronze Parquet** | **Polars** |
| 12 | Bronze → Iceberg tables | PyIceberg + Polars |
| 13 | Upserts, deletes, schema evolution, time travel | PyIceberg + Polars |
| 14 | Silver and gold models | DuckDB |
| 15 | Serving layer | ClickHouse |
| 16 | Capstone: incremental, idempotent pipeline | All of the above |

The **bronze** layer is the first landing zone of a lakehouse. Its job is to get raw data into a
reliable, typed, columnar format *without losing anything*. Good rows are cleaned up just enough
to be trustworthy, and bad rows are set aside where someone can see them instead of being dropped.

#### Setup
1. Change directories at the command line
   to be inside the `Exercise-11` folder `cd Exercises/Exercise-11`

2. Run `docker build --tag=exercise-11 .` to build the `Docker` image.

3. There is a file called `main.py` in the `Exercise-11` directory, this
   is where your `Python` code to complete the exercise should go.

4. To run your pipeline, run `docker-compose up run` from inside the `Exercises/Exercise-11` directory.
   Output is written to `Exercises/Exercise-11/output`.

5. To check your work, run `docker-compose up test`. The tests in `tests/test_bronze.py` describe
   exactly what "done" looks like. Do not edit them; make your code pass them.

#### The Data
`data/raw` holds three monthly exports of Chicago Divvy bike trips (January to March 2024, about
15,000 rides each). Generally the files look like this ...
```
ride_id,rideable_type,started_at,ended_at,start_station_name,start_station_id,end_station_name,end_station_id,start_lat,start_lng,end_lat,end_lng,member_casual
6EAE496E59863075,classic_bike,2024-03-15 14:16:25,2024-03-15 14:25:12,Mies van der Rohe Way & Chestnut St,15529,Streeter Dr & Grand Ave,13022,41.8985866514,-87.6219152258,41.892278,-87.612043,casual
```

Like most real-world exports, **these files are not perfectly clean or perfectly consistent with
each other.** Part of the exercise is finding out how. Look at the data before you write code.

#### Problem Statement
Implement `run(raw_dir, output_dir)` in `main.py` so it ingests every `.csv` file in `raw_dir`
into a bronze layer under `output_dir`.

1. **Read lazily.** Use `pl.scan_csv`, not `pl.read_csv`. Build up your transformations as a
   `LazyFrame` and only `collect` (or `sink`) at the end.

2. **Enforce a schema; don't infer one.** Every bronze row must have exactly these columns and types:

   | column | type |
   |---|---|
   | `ride_id`, `rideable_type` | `String` |
   | `started_at`, `ended_at` | `Datetime` (parsed from `YYYY-MM-DD HH:MM:SS`) |
   | `start_station_name`, `start_station_id`, `end_station_name`, `end_station_id` | `String` |
   | `start_lat`, `start_lng`, `end_lat`, `end_lng` | `Float64` |
   | `member_casual` | `String` |
   | `source_file` | `String`: the name of the file the row came from, e.g. `202401-divvy-tripdata.csv` |
   | `ingested_at` | `Datetime` in `UTC`: one timestamp for the whole run |

3. **Handle column drift.** If a file's columns differ from the expected ones, normalize them
   when you can tell what the column is. If a file has a column you don't recognize, or is missing
   one, `raise ValueError` naming the file and the columns. A pipeline that silently drops or
   misreads data is worse than one that stops.

4. **Reject bad rows; don't drop them.** A row is rejected if `ride_id` is missing, or
   `started_at` / `ended_at` is not a valid `YYYY-MM-DD HH:MM:SS` timestamp. Write every rejected
   row to `output_dir/bronze/_rejects/trips_rejects.parquet` with:
   - the original raw values as `String` (so someone can see what was wrong)
   - `source_file`
   - `reject_reason`: one of `missing_ride_id`, `invalid_started_at`, `invalid_ended_at`.
     If several apply, use the first one in that order.

5. **Deduplicate.** `ride_id` must be unique across the whole bronze output. Keep the first occurrence.

6. **Partition the output.** Write good rows as Parquet to `output_dir/bronze/trips`, partitioned
   hive-style by the year and month of `started_at`:
   ```
   output/bronze/trips/year=2024/month=1/<one or more files>.parquet
   output/bronze/trips/year=2024/month=2/...
   ```

7. **Be idempotent.** Running the pipeline twice must give the same result as running it once:
   no duplicated rows, no leftover files from the previous run.

Note: Your code should be encapsulated inside functions.

#### Questions to think about
You'll need these answers in later exercises.
- Why is it a bad idea to let Polars infer the type of `start_station_id`?
- Why keep rejected rows instead of dropping them? Who would use the rejects file?
- What problem do you run into if you try to append new months to these plain Parquet folders,
  or update one ride in them? (Exercise 12 introduces Apache Iceberg to fix exactly this.)

Extra Credit:
1. Use `sink_parquet` so the good rows are never fully materialized in memory.
2. Print a short run summary: rows read per file, rows written per partition, rejects by reason.
3. Add your own unit tests for the individual functions you wrote (column normalization,
   timestamp parsing, reject logic) using small hand-built DataFrames.

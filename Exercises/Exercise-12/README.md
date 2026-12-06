## Exercise 12 - Lakehouse Track, Part 2: Your First Apache Iceberg Table

In Exercise 11 you built a bronze layer out of plain Parquet folders. That works until you need to
add a month, fix one ride, or know what the data looked like last Tuesday. Plain folders give you
none of that safely. **Apache Iceberg** is an open *table format*: a layer of metadata on top of
Parquet files that gives you atomic commits, schema evolution, partitioning that readers understand
automatically, and a full history of every change (snapshots).

In this exercise you'll create a local Iceberg catalog and load the bronze data into a real
Iceberg table with `PyIceberg` and `Polars`.

| Exercise | Layer | Tools |
|---|---|---|
| 11 | Raw CSV → bronze Parquet | Polars |
| **12** | **Bronze → Iceberg tables** | **PyIceberg + Polars** |
| 13 | Upserts, deletes, schema evolution, time travel | PyIceberg + Polars |
| 14 | Silver and gold models | DuckDB |
| 15 | Serving layer | ClickHouse |
| 16 | Capstone: incremental, idempotent pipeline | All of the above |

#### Setup
1. Change directories at the command line
   to be inside the `Exercise-12` folder `cd Exercises/Exercise-12`

2. Run `docker build --tag=exercise-12 .` to build the `Docker` image.

3. There is a file called `main.py` in the `Exercise-12` directory, this
   is where your `Python` code to complete the exercise should go.

4. To run your pipeline, run `docker-compose up run` from inside the `Exercises/Exercise-12` directory.
   The Iceberg warehouse is written to `Exercises/Exercise-12/warehouse`.

5. To check your work, run `docker-compose up test`. Do not edit the tests; make your code pass them.

#### The Data
`data/bronze/trips` is the correct output of Exercise 11: Divvy bike trips for January to March 2024,
already typed, deduplicated and partitioned as `year=2024/month=<m>/`. (You can swap in your own
Exercise 11 output if you like.)

#### The Catalog
An Iceberg *catalog* keeps track of which tables exist and where each table's current metadata file
is. In production this is something like AWS Glue, Unity Catalog, Polaris or a REST catalog. Here we
use PyIceberg's `SqlCatalog` backed by a SQLite file, so everything runs locally. The `get_catalog()`
function in `main.py` is provided for you. Use it; don't change it.

#### Problem Statement
Implement `run(bronze_dir, warehouse_dir)` in `main.py`.

1. **Create the namespace and table.** Create the namespace `bronze` and the table `bronze.trips`.
   Define the schema explicitly with `pyiceberg.schema.Schema` and `NestedField`, with the columns
   in this order:

   | column | Iceberg type | required? |
   |---|---|---|
   | `ride_id` | `string` | **yes**, and it is the table's *identifier field* |
   | `rideable_type` | `string` | no |
   | `started_at`, `ended_at` | `timestamp` | **yes** |
   | `start_station_name`, `start_station_id`, `end_station_name`, `end_station_id` | `string` | no |
   | `start_lat`, `start_lng`, `end_lat`, `end_lng` | `double` | no |
   | `member_casual`, `source_file` | `string` | no |
   | `ingested_at` | `timestamptz` | no |

2. **Partition with a transform.** Partition the table by `month(started_at)`. This is Iceberg's
   *hidden partitioning*: there are no `year`/`month` columns in the table, and anyone who filters on
   `started_at` gets partition pruning for free. Drop the `year`/`month` columns that came from the
   Exercise 11 folder names.

3. **One snapshot per month.** Append the bronze partitions one month at a time, in chronological
   order, so the table ends up with exactly three `append` snapshots. Tag each snapshot with the
   snapshot summary property `bronze.partition` set to the folder it came from, e.g.
   `year=2024/month=1` (hint: `snapshot_properties`).

4. **Be idempotent.** This is a full rebuild: if `bronze.trips` already exists, drop it and
   recreate it, so running twice still gives three snapshots and 44,900 rows.

Hint: Polars marks every column as nullable, but Iceberg won't let you write a nullable column into
a `required` field. Look at `table.schema().as_arrow()`.

Note: Your code should be encapsulated inside functions.

#### Explore
After `docker-compose up run`, open `warehouse/bronze/trips/` and look around:
- `metadata/*.metadata.json`: one per commit. Open the newest one and find `snapshots`,
  `current-snapshot-id`, `schemas` and `partition-specs`.
- `metadata/snap-*.avro` (manifest lists) and `metadata/*-m0.avro` (manifests): the index of
  which data files belong to which snapshot.
- `data/started_at_month=2024-01/...`: the Parquet data files.

#### Questions to think about
- What actually happens on disk when you `append`? What makes the commit atomic?
- If someone queries the table while your second append is running, what do they see?
- Why is `month(started_at)` better than storing a separate `month` column and partitioning on that?

Extra Credit:
1. Read the table as of the first snapshot using Polars (`pl.scan_iceberg(table, snapshot_id=...)`)
   and confirm it only has January.
2. Use `table.inspect.snapshots()`, `table.inspect.files()` and `table.inspect.partitions()` to print
   a summary of the table.
3. Add a sort order on `started_at` and compare the min/max statistics in the data files before and after.

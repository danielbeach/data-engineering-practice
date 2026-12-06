## Exercise 13 - Lakehouse Track, Part 3: Upserts, Deletes, Schema Evolution and Time Travel

This is where a lakehouse earns its keep. With plain Parquet folders, changing one row means
rewriting files by hand and hoping nobody reads them halfway through. With Iceberg, updates,
deletes and schema changes are atomic commits, and every previous version of the table stays
queryable until you decide to clean it up.

You will apply a batch of real-world corrections to the `bronze.trips` table from Exercise 12,
then do the housekeeping every production Iceberg table needs.

| Exercise | Layer | Tools |
|---|---|---|
| 11 | Raw CSV → bronze Parquet | Polars |
| 12 | Bronze → Iceberg tables | PyIceberg + Polars |
| **13** | **Upserts, deletes, schema evolution, time travel** | **PyIceberg + Polars** |
| 14 | Silver and gold models | DuckDB |
| 15 | Serving layer | ClickHouse |
| 16 | Capstone: incremental, idempotent pipeline | All of the above |

#### Setup
1. Change directories at the command line
   to be inside the `Exercise-13` folder `cd Exercises/Exercise-13`

2. Run `docker build --tag=exercise-13 .` to build the `Docker` image.

3. There is a file called `main.py` in the `Exercise-13` directory, this
   is where your `Python` code to complete the exercise should go.

4. To run your pipeline, run `docker-compose up run` from inside the `Exercises/Exercise-13` directory.
   This first runs `setup_table.py`, which rebuilds the starting `bronze.trips` table in `./warehouse`
   (44,900 rides, three snapshots), and then runs your `main.py`.

5. To check your work, run `docker-compose up test`. Do not edit the tests; make your code pass them.

#### The Data
`data/corrections` holds two files that arrived after the bronze load:

- `ride_updates.parquet`: 350 rows with the same columns as `bronze.trips` plus a new
  `corrected_at` column.
  - 150 are **existing** rides whose missing end station has now been filled in.
  - 200 are **late-arriving** March rides that were never loaded.
- `deletes.csv`: 75 `ride_id`s that must be removed (a rider data deletion request).

#### Problem Statement
Implement `run(warehouse_dir, corrections_dir)` in `main.py`. Do these steps in this order:

1. **Bookmark the current state.** Create a tag called `pre_corrections` on the current snapshot.
   Tags are named, permanent pointers to a snapshot, which is how you keep an audit-friendly
   "before" version around.

2. **Evolve the schema.** Add a new optional `timestamptz` column `corrected_at`. No data files
   should be rewritten to do this. Existing rows simply read it as `null`.

3. **Delete.** Remove every ride listed in `deletes.csv`.

4. **Upsert.** Merge `ride_updates.parquet` into the table, matching on `ride_id`: matching rows are
   updated, new rows are inserted.

5. **Compact.** Every commit above added new data files. Rewrite the table so that each month
   partition has exactly **one** data file. (PyIceberg doesn't have a built-in compaction action yet,
   so think about how to rewrite the current contents of the table in a single commit.)

6. **Bookmark again.** Tag the resulting snapshot `post_corrections`.

7. **Expire old snapshots.** Expire every snapshot that isn't referenced by a tag or branch, so only
   the `pre_corrections` and `post_corrections` snapshots remain.

8. **Return a summary** dict exactly like this:
   ```python
   {"rows_before": 44900, "rows_after": 45025, "updated": 150, "inserted": 200, "deleted": 75}
   ```

Hint for step 4: PyIceberg's `upsert` reads the matching rows using the schema of the *current
snapshot*. Adding a column changes the table schema but doesn't create a snapshot, so an upsert that
comes straight after `update_schema()` fails with a field-name mismatch. That is why the delete
comes first in the step order.

Note: Your code should be encapsulated inside functions.

#### Questions to think about
- After step 7, can you still read the table as of `pre_corrections`? Why? What would happen if
  you also deleted the files that no snapshot references any more?
- PyIceberg implements deletes as *copy-on-write* (rewrite the affected files). What are
  *merge-on-read* delete files, and when would you prefer them?
- Why does compaction matter for query performance? What creates lots of small files in a real
  streaming or micro-batch pipeline?
- A rider asks you to delete their data. Is it actually gone after step 3? After step 7?

Extra Credit:
1. Print a before/after report for a few corrected rides using time travel against the two tags.
2. Use `table.inspect.history()` and `table.inspect.snapshots()` to print the table's change log,
   including each snapshot's operation and the summary counts (`added-records`, `deleted-records`).
3. Run the corrections twice without rebuilding the table. What should happen to the upsert and
   the tags? Make your `run` safe to rerun.

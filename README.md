## Data Engineering Practice Problems

One of the main obstacles of Data Engineering is the large
and varied technical skills that can be required on a 
day-to-day basis.

*** Note - If you email a link to your GitHub repo with all the completed
exercises, I will send you back a free copy of my ebook, Introduction to Data Engineering. ***

The aim of this repository is to help you develop and 
learn those skills. Generally, here are the high-level
topics that these practice problems will cover.

- Python data processing.
- csv, flat-file, parquet, json, etc.
- SQL database table design.
- Python + Postgres, data ingestion and retrieval.
- PySpark
- Data cleansing / dirty data.

### How to work on the problems.
You will need two things to work effectively on most all
of these problems. 
- `Docker`
- `docker-compose`

All the tools and technologies you need will be packaged
  into the `dockerfile` for each exercise.

For each exercise, you will need to `cd` into that folder and
run the `docker build` command, which will be listed in
the `README` for each exercise, follow those instructions.

### Beginner Exercises

#### Exercise 1 - Downloading files.
The [first exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-1) tests your ability to download a number of files
from an `HTTP` source and unzip them, storing them locally with `Python`.
`cd Exercises/Exercise-1` and see `README` in that location for instructions.

#### Exercise 2 - Web Scraping + Downloading + Pandas
The [second exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-2) 
tests your ability to perform web scraping, build uris, download files, and use Pandas to
do some simple cumulative actions.
`cd Exercises/Exercise-2` and see `README` in that location for instructions.

#### Exercise 3 - Boto3 AWS + s3 + Python.
The [third exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-3) tests a few skills.
This time, we  will be using a popular `aws` package called `boto3` to try to perform a multi-step
actions to download some open source `s3` data files.
`cd Exercises/Exercise-3` and see `README` in that location for instructions.

#### Exercise 4 - Convert JSON to CSV + Ragged Directories.
The [fourth exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-4) 
focuses more on file types `json` and `csv`, and working with them in `Python`.
You will have to traverse a ragged directory structure, finding any `json` files
and converting them to `csv`.

#### Exercise 5 - Data Modeling for Postgres + Python.
The [fifth exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-5) 
is going to be a little different than the rest. In this problem, you will be given a number of
`csv` files. You must create a data model/schema to hold these data sets, including indexes,
then create all the tables inside `Postgres` by connecting to the database with `Python`.


### Intermediate Exercises

#### Exercise 6 - Ingestion and Aggregation with PySpark.
The [sixth exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-6) 
Is going to step it up a little and move onto more popular tools. In this exercise, we are going
to load some files using `PySpark` and then be asked to do some basic aggregation.
Best of luck!

#### Exercise 7 - Using Various PySpark Functions
The [seventh exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-7) 
Taking a page out of the previous exercise, this one is focused on using a few of the
more common built-in PySpark functions `pyspark.sql.functions` and applying their
usage to real-life problems.

Many times, to solve simple problems, we have to find and use multiple functions available
from libraries. This will test your ability to do that.

#### Exercise 8 - Using DuckDB for Analytics and Transforms.
The [eighth exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-8) 
Using new tools is imperative to growing as a Data Engineer. DuckDB is one of those new tools. In this
exercise, you will have to complete a number of analytical and transformation tasks using DuckDB. This
will require an understanding of the functions and documentation of DuckDB.

#### Exercise 9 - Using Polars lazy computation.
The [ninth exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-9) 
Polars is a new Rust-based tool with a wonderful Python package that has taken Data Engineering by
storm. It's better than Pandas because it has both SQL Context and supports Lazy evalutation 
for larger-than-memory data sets! Show your Lazy skills!


### Advanced Exercises

#### Exercise 10 - Data Quality with Great Expectations
The [tenth exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-10) 
This exercise is to help you learn Data Quality, specifically a tool called Great Expectations. You will
be given an existing dataset in CSV format, as well as an existing pipeline. There is a data quality issue , 
and you will be asked to implement some Data Quality checks to catch some of these issues.


### Lakehouse Track
A multi-part track where you build one lakehouse pipeline end to end with `Polars`, `Apache Iceberg`,
`DuckDB` and `ClickHouse`. Each exercise builds on the output of the previous one and ships with
tests that define "done": run `docker-compose up test`.

#### Exercise 11 - Bronze Ingest with Polars
The [eleventh exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-11)
starts the track. You will lazily ingest three months of messy Divvy bike-trip CSVs into a typed,
partitioned Parquet bronze layer with `Polars`: enforcing a schema, handling column drift,
deduplicating, and routing bad rows to a rejects file instead of dropping them.

#### Exercise 12 - Your First Apache Iceberg Table
The [twelfth exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-12)
introduces Apache Iceberg. You'll create a local Iceberg catalog with `PyIceberg` and load the bronze data
into a real Iceberg table with an explicit schema, hidden partitioning by `month(started_at)`, and one
snapshot per month, then explore the metadata files that make it all work.

#### Exercise 13 - Upserts, Deletes, Schema Evolution and Time Travel
The [thirteenth exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-13)
applies a batch of real-world corrections to the Iceberg table: tag a snapshot, add a column without
rewriting data, delete rides, upsert late-arriving and corrected rides, compact small files, and expire
old snapshots, all while keeping the "before" version queryable with time travel.

#### Exercise 14 - Silver and Gold Models with DuckDB
The [fourteenth exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-14)
uses `DuckDB` to read the bronze Iceberg table in place and build the silver and gold layers of a medallion
architecture in SQL: cleaning and validity flags, daily station metrics, top routes per month with window
functions, and 7-day rolling totals, written back to the catalog as Iceberg tables.

#### Exercise 15 - A Serving Layer with ClickHouse
The [fifteenth exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-15)
puts `ClickHouse` in front of the lake. You'll query the gold Iceberg tables in place, then design native
`MergeTree` serving tables (sorting keys, partitions, tight types) and a materialized view feeding a
`SummingMergeTree`, and answer dashboard-style queries from them.

#### Exercise 16 - Capstone: An Incremental, Idempotent Pipeline
The [sixteenth exercise](https://github.com/danielbeach/data-engineering-practice/tree/main/Exercises/Exercise-16)
ties the track together. Build a pipeline that loads new monthly files incrementally, tracks a high-water
mark inside the table, deduplicates against existing data, commits atomically, refreshes only the affected
gold partitions, and blocks a bad file with data quality gates, safely rerunnable at any time.

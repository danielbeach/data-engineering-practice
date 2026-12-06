## Exercise #3 - Boto3 AWS + s3 + Python.

In this third exercise you will practice your Python skills again,
we will extend upon the idea of downloading files and start by 
retrieving files from an `s3` cloud bucket on `aws` in a multi-step process.

Working with the `Python` package `boto3` to interact with `aws` is very
common, and this will ensure you get an introduction to that topic.


#### Setup
1. Change directories at the command line 
   to be inside the `Exercise-3` folder `cd Exercises/Exercise-3`
   
2. Run `docker build --tag=exercise-3 .` to build the `Docker` image.

3. There is a file called `main.py` in the `Exercise-3` directory, this
is where you `Python` code to complete the exercise should go.
   
4. Once you have finished the project or want to test run your code,
   run the following command `docker-compose up run` from inside the `Exercises/Exercise-3` directory

#### AWS Credentials (required)
Common Crawl no longer allows anonymous (unsigned) requests to its `s3` bucket. If you
call `boto3` without credentials, or with `signature_version=UNSIGNED`, you will get
`An error occurred (403) ... Forbidden` / `Access Denied`.

To complete this exercise you need credentials from any AWS account (a free-tier account works;
the `commoncrawl` bucket is readable by any authenticated AWS user). Create an IAM user, attach the
`AmazonS3ReadOnlyAccess` managed policy (or any policy allowing `s3:GetObject` on `arn:aws:s3:::commoncrawl/*`),
create an access key for it, then export the credentials in your shell before running `docker-compose`:

```
export AWS_ACCESS_KEY_ID=your-access-key-id
export AWS_SECRET_ACCESS_KEY=your-secret-access-key
# export AWS_SESSION_TOKEN=...   # only if you use temporary credentials (SSO, assumed roles)
docker-compose up run
```

`docker-compose.yml` passes these environment variables into the container, and `boto3`
picks them up automatically. Never hard-code keys in `main.py` or commit them to git.

#### Problems Statement
AWS puts out some "common crawl" web data, available on `s3` to any authenticated
AWS user (see AWS Credentials above). http://commoncrawl.org/the-data/get-started/

Your task is two-fold, download a `.gz` file located in s3 bucket `commoncrawl`
and key `crawl-data/CC-MAIN-2022-05/wet.paths.gz` using `boto3`.

Once this file is downloaded, you must extract the file, open it, and 
download the file uri located on the first line using `boto3` again. Store the 
file locally and iterate through the lines of the file, printing each line to `stdout`.

Generally, your script should do the following ...
1. `boto3` download the file from s3 located at bucket `commoncrawl` and key `crawl-data/CC-MAIN-2022-05/wet.paths.gz`
2. Extract and open this file with Python (hint, it's just text).
3. Pull the `uri` from the first line of this file.
4. Again, download the that `uri` file from `s3` using `boto3` again.
5. Print each line, iterate to stdout/command line/terminal.

Extra Credit: 

1. DO NOT load the entire final file into memory before printing each line,
stream the file.
   
2. DO NOT download the initial `gz` file onto disk, download, extract, and read it in memory.

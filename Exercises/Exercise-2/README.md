## Exercise #2 - WebScraping and File Downloading with Python.

In this second exercise you will practice your Python skills again,
we will extend upon the idea of downloading files from `HTTP` sources
with Python, but add a twist.

You will have to scrape an `HTML` directory listing, compare modification
timestamps, and identify the correct file to build a URL for downloading it.


#### Setup
1. Change directories at the command line 
   to be inside the `Exercise-2` folder `cd Exercises/Exercise-2`
   
2. Run `docker build --tag=exercise-2 .` to build the `Docker` image.

3. There is a file called `main.py` in the `Exercise-2` directory, this
is where you `Python` code to complete the exercise should go.
   
4. Once you have finished the project or want to test run your code,
   run the following command `docker-compose up run` from inside the `Exercises/Exercise-2` directory

#### Problems Statement
You need to download a file of weather data from NOAA's directory listing:

https://www.ncei.noaa.gov/data/local-climatological-data/access/2021/

Use Python to scrape the listing and select the CSV file with the most recent
`Last modified` timestamp. If multiple CSV files share that timestamp, choose
the one whose filename comes first in ascending alphabetical order. Ignore
the parent-directory link and any entries that are not CSV files.

Do not hard-code a timestamp or filename, or manually look up a file number.
Parse the timestamps as dates and times, and use the selected entry's link to
build the download URL.

**Why no fixed date?** The previous instructions required `2024-01-19 10:27`,
but that timestamp is no longer present in the listing (checked November 30,
2026). NOAA can update file modification times even for historical weather
data. The `2021` directory is the year of the observations, not the year the
files were last modified. Keep using this directory; you do not need a different
observation year to complete the exercise. Your selected file and results may
change if NOAA updates the listing.

Once you have obtained the correct file, and downloaded it, you must load the file
into `Pandas` and find the record(s) with the highest `HourlyDryBulbTemperature`.
Compare temperatures numerically, not as strings, and exclude missing or
non-numeric values from the maximum calculation. Print all records tied for the
highest temperature, not just the first one.

Generally, your script should do the following ...
1. Fetch the contents of `https://www.ncei.noaa.gov/data/local-climatological-data/access/2021/`.
2. Scrape the CSV links and their modification timestamps, then select a file using the rules above.
3. Build the `URL` required to download this file, and write the file locally.
4. Open the file with `Pandas` and find all records with the highest numeric `HourlyDryBulbTemperature`.
5. Print the selected filename, modification timestamp, and matching records to stdout/command line/terminal.

Report a clear error if a request fails, the listing contains no CSV files, or
the downloaded file has no usable temperatures. If NOAA is temporarily
unavailable, retry later rather than silently switching datasets.

# Movie Medallion Pipeline — Part 1

Medallion (Bronze / Silver / Gold) data pipeline: TMDB API to SQL Server, built with Python and T-SQL. About 1,481 movies, a star schema for reporting, and every Silver and Gold script can be rebuilt from scratch.

TMDB API  ->  Bronze (raw JSON)  ->  Silver (cleaned tables)  ->  Gold (star schema + KPI views)

Bronze keeps the raw data untouched, Silver cleans and fixes it, and Gold organizes it for reporting and BI. Silver is built twice, once in T-SQL and once in pandas, so I could compare the two ways of doing the same job.
## How to run it

### Setup
- Get a TMDB API key.
- Create a `.env` file in the project root with:

TMDB_API_KEY=your_key_here
SQLSERVER_CONN=Driver={ODBC Driver 18 for SQL Server};Server=localhost;Database=movies;Trusted_Connection=yes;Encrypt=no;

- Install what's needed: `pip install requests pyodbc pandas numpy python-dotenv --break-system-packages`

### 1. Bronze
Create the database and the raw landing table first:
sql/00_create_bronze.sql

Then run the ingestion:
python src/ingest_bronze.py

Pulls about 1,481 movies from TMDB (from several endpoints — discover,
trending, popular, movie details, credits, genres). Saves the raw data
exactly as it comes back from the API, both as files (`data/bronze/`) and
in a SQL table (`bronze.raw_movies`), so I never have to call the API
again to fix a mistake later. Handles TMDB's rate limits and retries if a
request fails or the connection drops (this actually happened once during
a real run, so the retry logic is tested, not just theoretical).

### 2. Silver — run either or both
**T-SQL version:**(reads bronze.raw_movies, writes silver.*):
```sql
sql/00_create_bronze.sql
sql/10_clean_silver_tsql.sql
```
**Pandas version:**(reads the JSONL files in data/bronze/):
python src/clean_silver_python.py


Both only read from Bronze — they never call the API. The T-SQL version
writes to `silver.*` tables. The pandas version writes to CSV files in
`data/silver/` and to a separate SQL schema (`silver_pandas.*`) so it
doesn't overwrite the T-SQL version — that way I could compare both.

### 3. Gold
```sql
sql/20_build_gold.sql
```
Builds the star schema tables and two summary views a BI tool could use.
The Gold layer exposes business-ready tables and KPIs.

| Table/View | Purpose |
|------------|---------|
| gold.dim_movie | One row per movie |
| gold.dim_genre | Genres |
| gold.dim_language | Original languages |
| gold.dim_date | Release dates |
| gold.fact_movie | Budget, revenue, profit, ROI, runtime, rating, votes, popularity |
| gold.bridge_movie_genre | Links movies to genres (many-to-many) |
| gold.kpi_by_genre_year | Revenue, rating and movie counts by genre/year |
| gold.kpi_studio_performance | Studio revenue, budget, profit and ratings |

### Can I delete everything and rebuild it?
Yes — I actually tested this. I deleted the whole Silver and Gold schemas
and reran the scripts in order, and everything rebuilt with the exact
same numbers as before (1,481 movies, 19 genres, 3,256 movie-genre pairs,
3,812 movie-company pairs, 8,493 cast/crew rows). That's the actual proof
it's reproducible, not just an assumption.

## Problems I found in the data, and how I fixed them

- **Budget/revenue/runtime showing as 0** — a budget of 0 doesn't mean the
  movie was free, it means the data just wasn't there. I converted these
  to NULL instead of leaving them as 0.
- **Ratings with no votes(Fake ratings)** — some movies had a star rating even though nobody had
  voted (vote_count = 0). I nulled out the rating in that case too, since
  it isn't a real rating.
- **The same movie showing up more than once** — a movie can appear in
  discover, trending, popular, and movie_details all at once, sometimes
  with different amounts of detail filled in. I kept one row per movie,
  preferring the most complete version. I tested this specifically —
  3,081 combined rows from all sources correctly collapsed down to 1,481
  distinct movies.
- **Genres, cast, and production companies packed into one field** — TMDB
  returns these as lists inside each movie. I split them out into their
  own tables so each genre/actor/company gets its own row.
- **Missing or blank release dates** — some records had no date at all;
  I handled that instead of letting it break things.
- **Some column types coming out wrong in pandas** — when I wrote pandas'
  cleaned data into SQL, a couple of columns (like `release_year`) landed
  as plain text instead of numbers. I caught this by comparing the SQL
  column types between the two versions side by side, and fixed the
  mapping.
- **A real bug I found**: while building the Gold date table, I
  accidentally left out a DISTINCT, which caused the final movie table to
  balloon from 1,481 rows to over 3,200. I noticed because the row count
  didn't look right, tracked it down, and fixed it.
- **Revenue divided by budget could crash on a $0 budget** — I guarded
  that calculation so it returns an empty value instead of an error.

## Comparing the pandas version to the T-SQL version

Both versions produce the exact same row counts across all 5 tables. I
also picked 5 specific movies and checked their budget, revenue, date,
and rating matched exactly in both versions — they did.

**pandas felt easier for:** fixing the 0-to-null and fake-rating issues —
it reads more like plain conditions. It was also easier to just look at
the data directly while debugging.

**T-SQL felt easier for:** pulling apart the nested JSON — one command
(`OPENJSON`) turns a JSON blob straight into typed table columns, where
pandas needed more manual code to do the same thing. T-SQL also needed
real tuning — one query took over 5 minutes until I restructured it,
while pandas never had that kind of slowdown.

**Real difference I found:** pandas always saves dates with a time
attached, even for a plain date — I had to fix the SQL column type
specifically so it matched T-SQL's plain date format.

## Design choices worth explaining
The Gold date table is built only from dates that movies actually have, not a full calendar. A full calendar makes sense for something like daily sales, where "no activity that day" is meaningful. That is not really true for movie release dates.
Every time Gold is rebuilt, the surrogate key numbers are reassigned from scratch. That is fine for this project, but in a real company those keys would need to stay stable over time.
Bronze ingestion is append-only: running it twice stores the data twice. Silver removes the duplicates, so the results stay correct, but Bronze itself grows. In a real system I would add a load ID or a check before inserting.

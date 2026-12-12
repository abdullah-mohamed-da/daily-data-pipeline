# Daily Weather Data Pipeline

A small batch data pipeline that runs once a day on GitHub Actions. It pulls daily weather for Cairo and Alexandria from a free public API, keeps the raw response, cleans it into one typed row per city per day, models it as a star schema, runs a set of data quality checks, and commits the new data back to this repository.

If a check fails, the job fails and nothing is committed. The dataset in `data/` is the output of the last successful run.

## What it does, in one paragraph

Every night at 03:20 UTC a GitHub Actions job starts. It calls the Open-Meteo API for two cities and writes the exact JSON response into a dated folder (the bronze layer). It then reads every folder, flattens the nested JSON into one row per city per day, casts the numbers, and keeps only the newest version of each day (the silver layer). Those rows are turned into a fact table plus two dimensions with integer surrogate keys and an Unknown member row (the gold layer). Fourteen data quality checks then run against the result. If every check passes, the job commits the new partition and the refreshed tables; if one fails, the job exits non-zero and the commit step never runs.

## Architecture

```
Open-Meteo API  https://api.open-meteo.com/v1/forecast   (public, no key, no auth)
        |
        |  HTTPS GET, one request per city
        v
+------------------------------- BRONZE --------------------------------+
| data/bronze/dt=YYYY-MM-DD/location_id=<id>/response.json              |
| The exact response body, unmodified. One partition per run per city.  |
+-----------------------------------------------------------------------+
        |
        |  parse, cast types, deduplicate on (date, location_id)
        v
+------------------------------- SILVER --------------------------------+
| data/silver/daily_weather.csv                                         |
| One row per city per day. Floats and nulls, no nested JSON.           |
+-----------------------------------------------------------------------+
        |
        |  resolve natural keys to surrogate keys, add the Unknown member
        v
+-------------------------------- GOLD ---------------------------------+
| data/gold/fact_daily_weather.csv   grain: one row per date per city   |
| data/gold/dim_date.csv                                                |
| data/gold/dim_location.csv                                            |
+-----------------------------------------------------------------------+
        |
        |  14 data quality checks, each one able to fail the run
        v
GitHub Actions commits the new partition and the refreshed tables
```

## The layers

### Bronze: keep what arrived

`pipeline/ingest.py`

Bronze does no interpretation. It builds the request, calls the API, checks that the payload has the shape the next layer expects, and writes the raw bytes to a partition named after the run date and the city:

```
data/bronze/dt=2026-12-12/location_id=cairo-eg/response.json
```

Storing the response unchanged means any later layer can be rebuilt from what the API actually returned, not from what we remember it returned. If the API changes its schema or returns an error page, ingestion fails here rather than writing a plausible-looking empty table.

### Silver: one clean row per city per day

`pipeline/silver.py`

Each run asks for the last seven days plus today, so the same calendar day appears in up to eight bronze partitions. Silver exists to turn that overlap into one row:

- parse the nested `daily` arrays into flat records,
- cast values to floats and dates, with missing or unparseable values becoming `None` instead of silently becoming zero,
- drop records without a usable date or city,
- keep the row from the most recent run for each `(date, location_id)`,
- write `data/silver/daily_weather.csv`.

Deduplication is not decoration here. A forecast for today published yesterday is revised today, and the pipeline has to decide which version is the truth. It keeps the newest.

### Gold: a small star schema

`pipeline/gold.py`

```
        dim_date                          dim_location
   date_key (PK)                      location_key (PK)
   date                               location_id
   year / month / day                 location_name / country
   weekday_name / is_weekend          latitude / longitude / timezone
        \                                  /
         \                                /
          +------ fact_daily_weather -----+
                   date_key      (FK)
                   location_key  (FK)
                   temp_max_c
                   temp_min_c
                   temp_range_c
                   precipitation_mm
                   wind_speed_max_kmh
```

Grain: one row per date per city. The primary key is `(date_key, location_key)`.

Both dimensions carry an Unknown member at key `-1`. A fact row can therefore never point at a missing dimension row, and if a lookup does fall back to Unknown the quality gate catches it instead of hiding it.

`date_key` is the number of days since 2000-01-01, and `location_key` comes from the configured location list. Neither is a row number, so keys do not shift when history grows or an older partition is added.

## Data quality checks

`pipeline/quality.py` holds the checks, `pipeline/run.py` runs them after the gold layer is written. Each check returns a result instead of printing a warning, the run prints all of them, and any failure makes the process exit with code 1. The workflow stops there, so a bad batch is never committed.

| Check | What it proves |
| --- | --- |
| Primary key uniqueness on `fact_daily_weather` | One row per date per city. A duplicate would double-count in every later aggregate. |
| Primary key uniqueness on both dimensions | The dimension lookups return one row, not an arbitrary one. |
| Referential integrity `fact.date_key -> dim_date` | Every fact row has a real date behind it. |
| Referential integrity `fact.location_key -> dim_location` | Every fact row has a real city behind it. |
| Row count reconciliation, bronze distinct keys -> silver rows | Deduplication removed overlap and nothing else. |
| Row count reconciliation, silver rows -> fact rows | Modelling did not drop or invent a row. |
| Completeness of the silver key columns | No row is identified by a blank date or a blank city. |
| No Unknown member fallback in the fact table | Every natural key resolved. A `-1` here means a lookup failed silently. |
| Value ranges on the five measures | Temperatures, rainfall and wind sit inside ranges a human has thought about, so a unit change or a parsing bug fails the run. |

The tests in `tests/` do the same checks on small fixtures, including deliberately broken ones, so the gate itself is tested and not just trusted.

## The daily job

`.github/workflows/daily.yml`

1. Check out the repository.
2. Install the pinned dependencies.
3. `python -m pipeline.run` (bronze, silver, gold, quality gate).
4. `python -m pytest -q`.
5. Commit `data/` and push, with `contents: write` permission. If the data is unchanged, the commit step is skipped.

It runs on the schedule `20 3 * * *` (03:20 UTC, 05:20 in Cairo) and can be started by hand from the Actions tab with **Run workflow**.

## Running it locally

Python 3.10 or newer. No API key, no account, no cloud resources.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# fetch today's data and rebuild every layer
python -m pipeline.run

# rebuild silver and gold from the bronze partitions already on disk
python -m pipeline.run --skip-fetch

# run the test suite
python -m pytest -q
```

`python -m pipeline.run` prints one line per layer and then the full check report. It exits with code 1 if any check fails.

The tests do not touch the network. One test that calls the live API is skipped unless you set `RUN_NETWORK_TESTS=1`.

To point the pipeline at another data directory, set `PIPELINE_DATA_DIR`.

## Repository layout

```
.github/workflows/daily.yml   the scheduled job
pipeline/
  config.py                   API endpoint, cities, ranges, paths
  ingest.py                   bronze: fetch and land the raw response
  silver.py                   silver: type, clean, deduplicate
  gold.py                     gold: star schema and surrogate keys
  quality.py                  the data quality checks
  run.py                      entry point and quality gate
tests/                        pytest suite, including broken-data cases
data/bronze/                  raw responses, partitioned by run date and city
data/silver/daily_weather.csv
data/gold/                    fact and dimension tables
requirements.txt
```

## Design decisions

**Standard library only, apart from pytest.** The whole pipeline is `urllib`, `json`, `csv` and `datetime`. At this size a framework would hide more than it would help, and anyone can read every line.

**CSV instead of Parquet.** The tables are a few hundred rows. CSV opens in Excel, diffs in a pull request, and needs no extra dependency.

**Gold is rebuilt from silver on every run, not merged into.** At this size a full rebuild is cheaper and simpler than an incremental merge, and it makes the run idempotent: running it twice produces the same files.

**Eight days of overlap per run.** Asking for the last week on every run means the pipeline survives a missed day, and gives deduplication something real to do.

**The quality gate fails the process, not a log line.** A warning in a log is a warning nobody reads at 3am. A non-zero exit code stops the workflow before the commit step.

## Limitations

- One run per day, one API, two cities. It is deliberately small.
- Gold is rebuilt each run, so there is no history of what a value looked like before a forecast revision. Silver keeps the newest version only.
- No alerting beyond the failed workflow run in the Actions tab.
- Backfilling is limited to what the API returns for one request. A longer history would need the archive endpoint and a loop over date ranges.

## Data source

[Open-Meteo](https://open-meteo.com/) provides free weather data for non-commercial use without an API key. The pipeline uses the forecast endpoint with `past_days=7` and `forecast_days=1`, which returns daily maximum and minimum temperature, total precipitation, and maximum wind speed for each city in its local timezone.

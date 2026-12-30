# NYC Taxi Trip Pipeline on Databricks

A batch data pipeline that turns raw NYC taxi trip CSVs into reporting tables using the medallion architecture (bronze, silver, gold).

**Stack:** Databricks, PySpark, Spark SQL, Delta Lake, Unity Catalog, Databricks Asset Bundles, pytest, GitHub Actions

```mermaid
flowchart LR
    V[CSV files in a<br/>Unity Catalog volume] --> B[Bronze<br/>raw strings]
    B --> S[Silver<br/>typed, validated, enriched]
    B --> Q[Quarantine<br/>rejected rows + reason]
    S --> G[Gold<br/>revenue and demand tables]
```

## Layers

| Layer | Tables | What happens |
|---|---|---|
| Bronze | `bronze_taxi_trips`, `bronze_taxi_zones` | Loads the CSVs unchanged, adding source file and load time |
| Silver | `silver_taxi_trips_enriched` | Removes exact duplicates, casts types, validates, adds trip duration, joins pickup and dropoff zones |
| Silver | `silver_taxi_trips_quarantine` | Holds rejected rows with every rule they failed |
| Gold | `gold_zone_revenue`, `gold_peak_hours`, `gold_time_of_day_revenue`, `gold_pickup_dropoff_time` | Revenue and trip counts by zone, hour and time of day |

## Design decisions

- **Safe to rerun.** Each run fully overwrites its tables, so a retry never duplicates data. This suits a single static file; a continuous feed would need incremental loading (Auto Loader and `MERGE`).
- **Bad rows are kept, not dropped.** Bad dates and numbers become `NULL` through `try_to_timestamp` and `try_cast`, then go to quarantine rather than failing the job.
- **Counts must reconcile.** Silver plus quarantine must equal the unique bronze rows. Otherwise the job stops before gold is refreshed.
- **Zone lookup is deduplicated.** A repeated `LocationID` would otherwise multiply trips and inflate revenue.

A trip is rejected if a timestamp is invalid, dropoff is before pickup, a location is missing, or the distance or total is not positive.

## Run it on Databricks

You need a Unity Catalog workspace with serverless compute, and `taxi_trip_data_raw.csv` and `taxi_zone_lookup.csv` in a volume. The zone file needs the columns `LocationID`, `ZoneName`, `Latitude` and `Longitude`.

With the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) signed in, deploy and run the job:

```bash
databricks bundle deploy
databricks bundle run taxi_medallion
```

The defaults for `catalog`, `schema` and `source_path` are in `databricks.yml`. Override them with `--var`, for example `databricks bundle deploy --var="catalog=main,schema=taxi,source_path=/Volumes/main/taxi/raw"`.

You can also open the repo as a Git folder and run the notebooks in order: bronze, silver, gold.

## Tests

The tests run the actual notebooks twice, end to end, on local Spark and Delta using a small sample with known errors. They need Java 17 or 21.

```bash
pip install -r requirements-dev.txt
pytest
```

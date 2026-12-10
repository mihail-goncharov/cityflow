# Data pipeline

How one month of NYC Yellow Taxi trips moves from the TLC website to the Gold
tables, and how Dagster runs it. This is an overview; the runbooks with every
rule, schema and failure case are linked in each section.

## 1. Raw, Bronze, Silver and Gold data flow

```mermaid
flowchart LR
    TLC["TLC CloudFront<br/>yellow_tripdata_YYYY-MM.parquet"]

    subgraph INGEST["1. Ingestion (cityflow.ingestion)"]
        D["download<br/>retries 5xx"] --> V["validate<br/>raw data contract"] --> P["publish<br/>verify SHA-256"]
    end

    subgraph TRANSFORM["2. Transform (cityflow.transform)"]
        B["Bronze<br/>+ lineage, row ID"] --> R{"quality rules<br/>21 reject reasons"}
        R -->|accepted| S["Silver<br/>cents, date, hour,<br/>duration, flags"]
        R -->|rejected| Q["Quarantine<br/>+ reject_reasons"]
    end

    subgraph GOLDB["3. Gold (dbt + DuckDB)"]
        STG["staging<br/>stg_silver_trips, dims"] --> MARTS["marts<br/>fct_trips, daily, hourly, zone"]
        STG --> STATUS["pipeline status<br/>months, rules, build"]
    end

    TLC --> D
    P -->|"raw/ + manifest.json"| B
    S -->|"silver/ + manifest.json<br/>+ quality_summary.json"| STG
    MARTS --> DB[("cityflow.duckdb")]
    STATUS --> DB
    DB --> DASH["Streamlit dashboard"]
```

| Step | Input | Output | Command |
|---|---|---|---|
| Ingestion | TLC file for the month | `raw/.../yellow_tripdata_<YYYY-MM>.parquet` + `manifest.json` | `python -m cityflow.ingestion --month YYYY-MM` |
| Transform | the published Raw file | Bronze, Quarantine, Silver (in that order) + manifests + `quality_summary.json` | `python -m cityflow.transform --month YYYY-MM` |
| Gold | every published Silver month in `source_months` | tables in `cityflow.duckdb` | `dbt build` (see [`gold.md`](gold.md)) |

## 2. Ingestion: Raw

1. **Download** streams the file to a `.part` file. Server errors (5xx),
   transport errors and incomplete downloads are retried up to 3 times; a 4xx
   fails at once.
2. **Validate** runs the raw data contract in order: the URL is the expected
   one, the file is not empty, the Parquet schema has every required column,
   every data page can be decoded, and the checksum matches the recorded
   baseline. A file that fails any check is never uploaded.
3. **Publish** is driven by `manifest.json` next to the object: it creates the
   manifest as `pending` with a conditional write (only one concurrent run
   wins), uploads, verifies the stored bytes by SHA-256 and flips the manifest
   to `published`. A rerun with the same file is `skipped`; an interrupted run
   is `recovered`; a different file for an already published month is refused.

Details: [`ingestion.md`](ingestion.md), [`raw_data_contract.md`](raw_data_contract.md).

## 3. Transform: Bronze, Silver and Quarantine

- **Bronze** keeps every source row unchanged and adds lineage: source month,
  source object, SHA-256 and a `source_row_id` numbered by position.
- **Quality rules** mark each row with every reason it fails, for example
  `fare_not_positive`, `distance_too_high`, `dropoff_before_pickup`,
  `pickup_outside_month`, missing or non-finite values and invalid location
  IDs. A row with at least one reason goes to Quarantine; the rest go to
  Silver.
- **Silver** stores money in integer cents and adds `pickup_date`,
  `pickup_hour`, `trip_duration_seconds` and flags (Flex Fare, unknown zone).
- **Checks before upload:** `accepted + rejected = input`. Silver is published
  last, so its `published` manifest means the whole month is done.

How the pipeline handles data problems:

| Problem | Handling |
|---|---|
| Null in a required column (fare, distance, timestamps, total) | rejected with a `missing_*` reason |
| NaN or infinite numbers | rejected with a `non_finite_*` reason |
| Invalid values (negative fare, 0 distance, drop-off before pickup, trip over 5 hours, pickup outside the month) | rejected with the matching reason; every reason is kept |
| Null optional fields on Flex Fare trips | kept, flagged as Flex Fare |
| Unknown zones 264 and 265 | kept, flagged as unknown zone |
| Identical rows | kept: TLC has no trip ID, so each row is a trip and gets its own `source_row_id` |

Details: [`medallion.md`](medallion.md) (schemas, every rule, the January 2025
result).

## 4. Gold: dbt and DuckDB

dbt reads Silver Parquet straight from RustFS through DuckDB's `httpfs`
extension, builds the staging views, the intermediate view and the mart
tables, and runs every data test and unit test. Each build replaces the tables
from all months listed in `source_months`, so a rebuild never duplicates rows.
The tables are described in [`data-model.md`](data-model.md); commands and
measured builds are in [`gold.md`](gold.md).

## 5. Dagster orchestration workflow

Dagster runs the three steps as assets. `raw_trips` and `medallion_layers` are
partitioned by month; `gold_marts` is one dbt build over every published month.

```mermaid
flowchart LR
    subgraph PART["Monthly partition, e.g. 2025-02"]
        RAW["raw_trips<br/>ingest_month"] --> MED["medallion_layers<br/>bronze/yellow_trips<br/>silver/yellow_trips<br/>quarantine/yellow_trips"]
    end
    MED --> GOLD["gold_marts<br/>dbt build<br/>(dbt tests = asset checks)"]

    SCHED(["weekly_new_month<br/>Monday 06:00 UTC"]) -.->|"next month,<br/>if TLC published it"| JOB["job monthly_pipeline"]
    UI(["Dagster UI:<br/>materialize / backfill"]) -.-> JOB
    JOB --> RAW
```

How a scheduled run proceeds:

```mermaid
sequenceDiagram
    participant S as Schedule weekly_new_month
    participant T as TLC
    participant D as Dagster run (one at a time)
    participant R as RustFS
    participant G as Gold DuckDB

    S->>R: newest month with published Silver?
    S->>T: HEAD next month's file
    alt not published, month not over, or run already queued
        S-->>S: skip, try again next week
    else published
        S->>D: start monthly_pipeline for the month
        D->>T: download (raw_trips)
        D->>R: publish raw/ + manifest
        D->>R: publish bronze/, quarantine/, silver/ (medallion_layers)
        D->>G: dbt build over all published months (gold_marts)
        D-->>D: record row counts, outcome, failed stage as run metadata
    end
```

- **One run at a time.** `dagster.yaml` limits the run queue to one run, so
  two runs never write the same month or the Gold file together.
- **Reruns are safe.** Rerunning a month gives `skipped` in Raw, rebuilds the
  same layers and rebuilds Gold without duplicates.
- **Failures name their stage** (`config`, `download`, `validate`, `publish`,
  `input`, `transform`, `storage`, `dbt`) in the run metadata, and the
  previous Gold tables stay until a build succeeds.

Details: [`orchestration.md`](orchestration.md) (asset graph, partitions,
backfills, failed runs, operator runbook).

## 6. Running the pipeline

| Goal | How |
|---|---|
| One month by hand | the three commands in section 1, in order (README, sections 5–7) |
| One month in Dagster | Dagster UI → `monthly_pipeline` → pick the partition → materialize |
| Several months | Dagster UI → backfill the selected partitions |
| New months automatically | turn on the `weekly_new_month` schedule |
| Without RustFS (tests, CI) | the pipeline fixture: fake TLC server, moto S3, real dbt ([`testing.md`](testing.md)) |

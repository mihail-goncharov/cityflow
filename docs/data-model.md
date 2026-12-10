# Data model

The Gold layer: the tables dbt builds in `cityflow.duckdb`, their grain, keys,
relationships and the tests that protect them. Every metric built on these
tables is defined in [`kpi_dictionary.md`](kpi_dictionary.md); commands,
configuration and measured builds are in [`gold.md`](gold.md).

## 1. Gold-layer data model

```mermaid
erDiagram
    dim_zone ||--o{ fct_trips : "pickup_location_id"
    dim_zone ||--o{ fct_trips : "dropoff_location_id"
    dim_payment_type ||--o{ fct_trips : "payment_type"
    dim_zone ||--o{ mart_pickup_zone_daily : "pickup_location_id"
    pipeline_months ||--o{ pipeline_rule_counts : "source_month"

    fct_trips {
        varchar source_month PK "YYYY-MM"
        bigint source_row_id PK "row position in Raw"
        date pickup_date
        int pickup_hour "0-23"
        int pickup_location_id FK
        int dropoff_location_id FK
        int payment_type FK
        double trip_distance_miles
        bigint trip_duration_seconds
        bigint fare_amount_cents
        bigint tip_amount_cents
        bigint total_amount_cents
    }
    dim_zone {
        int location_id PK "1-265"
        varchar borough
        varchar zone
        varchar service_zone
        boolean is_unknown_zone "264, 265"
    }
    dim_payment_type {
        int payment_type PK "0-6"
        varchar payment_type_name
    }
    mart_daily_trips {
        date pickup_date PK
        varchar source_month
        bigint trip_count
        bigint total_fare_cents
        bigint total_charged_cents
        double avg_trip_distance_miles
        double avg_trip_duration_seconds
    }
    mart_hourly_demand {
        date pickup_date PK
        int pickup_hour PK "0-23"
        varchar source_month
        bigint trip_count
        bigint total_fare_cents
        bigint avg_fare_cents
    }
    mart_pickup_zone_daily {
        date pickup_date PK
        int pickup_location_id PK
        varchar source_month
        varchar pickup_borough
        varchar pickup_zone
        varchar pickup_service_zone
        boolean is_unknown_pickup_zone
        bigint trip_count
        bigint total_fare_cents
        double avg_trip_distance_miles
        double avg_trip_duration_seconds
    }
    pipeline_months {
        varchar source_month PK
        timestamp processed_at
        bigint input_rows
        bigint accepted_rows
        bigint rejected_rows
    }
    pipeline_rule_counts {
        varchar source_month PK
        varchar rule PK
        bigint rejected_rows
    }
    gold_build {
        timestamp built_at
        varchar source_months
        bigint trips
        date first_pickup_date
        date last_pickup_date
    }
```

The relationships to `dim_zone` and `dim_payment_type` are tested by dbt
`relationships` tests on `stg_silver_trips`, the only model `fct_trips` and the
marts are built from (section 4).

## 2. Tables

| Table | Grain (unique key) | Built from | Used by |
|---|---|---|---|
| `fct_trips` | one accepted trip: `(source_month, source_row_id)` | `stg_silver_trips` | dashboard KPIs, charts and filters |
| `dim_zone` | one TLC zone: `location_id` | seed `taxi_zone_lookup.csv` (265 zones) | zone names in charts and filters |
| `dim_payment_type` | one payment code: `payment_type` | seed `payment_type_lookup.csv` (0 Flex Fare … 6 Voided trip) | payment names in charts and filters |
| `mart_daily_trips` | one pickup date | `stg_silver_trips` | daily trend queries |
| `mart_hourly_demand` | one pickup date and hour | `stg_silver_trips` | demand by hour |
| `mart_pickup_zone_daily` | one pickup date and pickup zone | `int_trips_with_pickup_zone` | busiest zones |
| `pipeline_months` | one Silver month | Silver manifests and quality summaries | dashboard status page |
| `pipeline_rule_counts` | one month and reject rule | quality summaries | dashboard status page |
| `gold_build` | exactly one row: the last build | all the tables above | "last successful build" on the status page |

Conventions:

- **Money is in integer US cents** (`*_cents`), converted to dollars only for
  display. Averages of cents are rounded half away from zero.
- **Distances are in miles, durations in seconds.**
- **`source_month`** on every table says which Silver month a row came from,
  so each number can be traced back to its Raw file and manifest.
- **Unknown zones (264, 265) are kept** and flagged; dashboard rankings leave
  them out.

## 3. dbt model lineage

```mermaid
flowchart LR
    SRC[("source silver.yellow_trips<br/>Parquet + manifests +<br/>quality summaries")]
    ZSEED["seed<br/>taxi_zone_lookup"] --> DZ["dim_zone"]
    PSEED["seed<br/>payment_type_lookup"] --> DP["dim_payment_type"]

    SRC --> STG["stg_silver_trips"]
    SRC --> QS["stg_quality_summaries"]
    SRC --> SM["stg_silver_manifests"]

    STG --> FCT["fct_trips"]
    STG --> DAILY["mart_daily_trips"]
    STG --> HOURLY["mart_hourly_demand"]
    STG --> INT["int_trips_with_pickup_zone"]
    DZ --> INT --> ZONE["mart_pickup_zone_daily"]

    QS --> PM["pipeline_months"]
    SM --> PM
    QS --> PR["pipeline_rule_counts"]

    FCT --> GB["gold_build"]
    DAILY --> GB
    HOURLY --> GB
    ZONE --> GB
    PM --> GB
    PR --> GB
```

| Folder | Materialized as | Purpose |
|---|---|---|
| `models/staging/` | views | rename Silver columns to Gold names, dimensions from seeds, manifests and summaries |
| `models/intermediate/` | view | trips joined to the pickup zone |
| `models/marts/` | tables | everything the dashboard and analysts read |

Gold trusts Silver: staging does no filtering and no `DISTINCT`, so every
accepted trip is counted exactly once.

## 4. Data quality tests

`dbt build` runs every test right after the model it covers; a failing test
fails the build and skips every model that depends on it, so `gold_build` keeps
the row of the last successful build.

| Test type | Where | Examples |
|---|---|---|
| `not_null` | almost every column of every model | keys, dates, counts, money columns |
| `unique` | single-column keys | `mart_daily_trips.pickup_date`, `dim_zone.location_id`, `dim_payment_type.payment_type`, `pipeline_months.source_month` |
| `accepted_values` | closed sets | `pickup_hour` in 0–23; `stg_silver_manifests.publication_status` is `published` |
| `relationships` | foreign keys | `stg_silver_trips.pickup_location_id` and `dropoff_location_id` → `dim_zone.location_id`; `payment_type` → `dim_payment_type.payment_type` |
| singular SQL tests (`dbt/tests/`) | multi-column keys and reconciliation | unique `(source_month, source_row_id)` in `fct_trips`; every mart and `fct_trips` reconcile with Silver row counts and sums; `gold_build` has one row |
| dbt unit tests (`_unit_tests.yml`) | model logic on hand-written rows | identical trips are both counted; averages round half away from zero; the zone join uses the ID, not the name; unknown zones are kept; empty input gives no rows |

On the test fixture a build runs 114 data tests and 12 unit tests. How the
tests are run in CI is in [`testing.md`](testing.md); every test is listed in
[`gold.md`](gold.md), section 5.

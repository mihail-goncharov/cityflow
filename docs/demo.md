# Final demonstration

A 10–15 minute demonstration of CityFlow Analytics: what to show, what to say
and what to prepare. Times are targets; the total is about 14 minutes plus
questions.

## Plan at a glance

| # | Block | Time | Shown on screen |
|---|---|---|---|
| 1 | Objectives and business value | 1:00 | README, dashboard screenshot |
| 2 | Architecture and technology selection | 1:30 | `docs/architecture.md` diagram |
| 3 | NYC taxi source data | 1:00 | TLC page, `docs/dataset.md` numbers |
| 4 | RustFS object storage | 1:30 | RustFS console, a `manifest.json` |
| 5 | Polars transformations | 1:30 | `docs/data-pipeline.md`, `quality_summary.json` |
| 6 | DuckDB and dbt models | 1:30 | dbt lineage, live `dbt build` on the fixture |
| 7 | Dagster pipeline execution | 2:00 | Dagster UI: asset graph, a run, partitions |
| 8 | Streamlit dashboard | 2:00 | Trips page with filters, Pipeline status page |
| 9 | Automated testing and CI/CD | 1:30 | Forgejo Actions run, coverage summary |
| 10 | Challenges, lessons learned, future improvements | 1:30 | this document, section 10 |

## Before the demo

Do these on the day, at least 30 minutes before:

- [ ] SSH tunnel to the dev VM open for ports 9000, 9001, 3000 and 8501:
      `ssh -L 9000:127.0.0.1:9000 -L 9001:127.0.0.1:9001 -L 3000:127.0.0.1:3000 -L 8501:127.0.0.1:8501 <user>@cityflow-dev`
- [ ] On the VM, every service is healthy:
      `docker compose --profile orchestration --profile dashboard ps`
- [ ] Gold is built for at least January and February 2025 (dashboard
      Pipeline status page shows both months).
- [ ] The last CI run on `main` is green; its page is open in a browser tab.
- [ ] Browser tabs, in order: README on Forgejo, `docs/architecture.md`,
      RustFS console (http://127.0.0.1:9001), Dagster
      (http://127.0.0.1:3000), dashboard (http://127.0.0.1:8501), CI run.
- [ ] A terminal in the project folder with `uv sync --locked` done, font
      large enough to read on a shared screen.
- [ ] Dashboard filters reset; a Dagster run of one month already in the run
      history (to show instead of waiting for a live run).

**Fallback.** If the VM or tunnel is unavailable, use the screenshots in
`docs/images/`, the diagrams in the docs, and run the local parts (section 6
`dbt build` on the fixture, section 9 unit tests) that need no network.

## 1. Objectives and business value (1:00)

**Show:** README "Project overview" and "Business objectives"; the dashboard
screenshot.

**Say:**
- The goal was to build the whole data engineering cycle on real public data:
  ingestion, layered storage, data quality, an analytical model,
  orchestration, a dashboard, CI/CD and deployment.
- The business questions: how demand changes by day, hour and zone, how
  passengers pay, what trips cost, and how much of the source data can be
  trusted.
- The platform runs the same way on a laptop, the homelab VM or a cloud VM;
  only configuration differs.

## 2. Architecture and technology selection (1:30)

**Show:** the high-level diagram and the technology table in
`docs/architecture.md`.

**Say:**
- Data moves through medallion layers: Raw, Bronze, Silver with Quarantine,
  and Gold. Each layer is written by one step and read by the next.
- RustFS is the shared storage; DuckDB holds Gold in one file; Dagster runs
  the steps; Streamlit reads only Gold.
- Choices: Polars for streaming a 3.5 million row month in about 2 GB;
  DuckDB to read Parquet from S3 without a database server; dbt for tested
  SQL models; Dagster for monthly partitions and backfills; uv for
  reproducible environments.

## 3. NYC taxi source data (1:00)

**Show:** the TLC trip record page; README "Initial findings".

**Say:**
- One Parquet file per month, about 59 MB and 3,475,226 rows for January
  2025, 20 columns, published about two months late.
- Profiling found real problems: 6.45% of rows have zero or negative fares,
  zero distance, impossible timestamps or trips longer than 5 hours; 15.5% are
  Flex Fare trips with missing passenger and surcharge fields.
- TLC data has no trip ID and no time zone, and it changes schema: January
  2025 added `cbd_congestion_fee`.

## 4. RustFS object storage (1:30)

**Show:** RustFS console → bucket → `raw/nyc_tlc/yellow_taxi/year=2025/month=01/`
→ open `manifest.json`. Then the `bronze/`, `silver/` and `quarantine/`
folders for the same month.

**Say:**
- Every layer follows `<layer>/nyc_tlc/yellow_taxi/year=YYYY/month=MM/`, so
  one month can be rebuilt on its own.
- The manifest records the SHA-256, size, source URL and status. Publication
  is a state machine: `pending` → upload → verify by reading the bytes back →
  `published`.
- Rerunning ingestion is safe. Live, if the tunnel is up:
  `uv run --env-file .env python -m cityflow.ingestion --month 2025-01`
  ends with outcome `skipped` in a few seconds.
- All S3 access goes through one adapter, `S3StorageAdapter`, which tests
  replace with an in-memory fake.

## 5. Polars transformations (1:30)

**Show:** the flow diagram and the "data problems" table in
`docs/data-pipeline.md`; `docs/examples/quality_summary_2025-01.json`.

**Say:**
- Bronze keeps every row unchanged and adds lineage, including a row ID by
  position, so identical trips stay distinguishable.
- Quality rules with 22 reject reasons mark each row with every reason it fails. Failing rows go
  to Quarantine with their reasons; nothing is silently dropped.
- Silver stores money in integer cents and adds date, hour, duration and
  flags.
- Before upload the transform checks `accepted + rejected = input`. January:
  3,475,226 in, 3,251,195 accepted, 224,031 rejected; about 4 minutes and
  2 GB peak, streamed, not loaded at once.

## 6. DuckDB and dbt analytical models (1:30)

**Show:** the ER diagram and lineage in `docs/data-model.md`. Then run live
(about 10 seconds, no network needed):

```bash
work="$(mktemp -d)"
uv run python -m cityflow.gold.fixture "$work"
CITYFLOW_SILVER_ROOT="$work/silver/nyc_tlc/yellow_taxi" \
CITYFLOW_DUCKDB_PATH="$work/cityflow.duckdb" \
  uv run dbt build --project-dir dbt --profiles-dir dbt \
    --target-path "$work/target" --log-path "$work/logs"
```

**Say:**
- dbt reads Silver Parquet straight from RustFS through DuckDB and builds a
  trip fact table, zone and payment dimensions, daily, hourly and zone marts,
  and pipeline status tables.
- The build runs 114 data tests (`not_null`, `unique`, `accepted_values`,
  `relationships`, reconciliation with Silver) and 12 unit tests; any failure
  stops it. The result line is `PASS=141 ... ERROR=0`.
- January and February together, 6,556,228 trips, build in about 16 seconds
  and reconcile exactly with Silver.

## 7. Dagster pipeline execution (2:00)

**Show:** Dagster UI → asset graph (`raw_trips` → Bronze/Silver/Quarantine →
dbt models) → Partitions view → a completed run of one month and its
metadata (row counts, outcome) → Schedules (`weekly_new_month`).

**Say:**
- The same library code as the command line runs as assets with monthly
  partitions; dbt tests appear as asset checks.
- One run at a time, so two runs never write the same month or the Gold file.
- A failed run names its stage; rerunning a month changes nothing; a backfill
  of several months leaves other months alone. Integration tests check each
  of these.
- Every Monday the schedule checks whether TLC has published the next month
  and runs it only then.

## 8. Streamlit dashboard (2:00)

**Show:** the Trips page. Then filter live:
1. Pickup zone "JFK Airport (Queens)" → trips and charts change.
2. Payment type "Cash" → point at **Average card tip** showing `–`.
3. **Reset filters**.
Then the **Pipeline status** page.

**Say:**
- The dashboard reads only Gold, read-only, so it never blocks the pipeline;
  while Gold is being rebuilt it shows a message instead of an error.
- "Total charged" is labelled as not revenue, and the tip is averaged over
  card trips only, because cash tips are not recorded.
- The status page shows the last successful build and how many rows each rule
  rejected, so every number can be traced back to its source.

## 9. Automated testing and CI/CD (1:30)

**Show:** the Forgejo Actions run on `main`: the list of steps and the coverage
summary; `docs/deployment.md` CI/CD diagram.

**Say:**
- Over 500 tests with about 98% branch coverage (the gate is 80%). Unit tests
  use tiny datasets; integration tests run real Dagster and dbt against a fake
  TLC server and an in-memory S3, so no credentials or downloads are needed.
- Every pull request runs Ruff lint and format, mypy, pytest with coverage,
  Gitleaks, pip-audit, ShellCheck and a Compose check; any failure blocks the
  merge and the deployment.
- After CI passes on `main`, deployment connects to the VM over SSH with keys
  stored as Forgejo secrets, deploys that exact revision and keeps all data in
  host folders, so a deployment never loses data. Rollback is redeploying the
  previous commit.

## 10. Challenges, lessons learned and future improvements (1:30)

**Challenges** (pick three that fit the time):

| Challenge | What we did |
|---|---|
| The S3 ETag is not a SHA-256 (multipart uploads) | verify an upload by reading the object back and hashing it |
| Two runs publishing the same month | the manifest is created with a conditional write; only one run wins |
| An interrupted run leaves half-published data | a `pending` manifest is recovered or redone on the next run |
| A month does not fit comfortably in memory | Polars lazy reading and streaming writes, about 2 GB peak |
| Identical rows and no trip ID | keep them and give each a row ID by position |
| TLC schema change in January 2025 | `cbd_congestion_fee` is required; earlier months are a documented limitation |
| Polars crashed on the CI VM's CPU | the Polars compatibility runtime in CI |
| DuckDB allows one writer | the dashboard opens Gold read-only per query and shows a message during rebuilds |

**Lessons learned:**
- Idempotency has to be designed in from the start: manifests and checksums
  made every rerun and recovery safe.
- Validate before publishing: bad data never reaches a layer others read.
- Fake only the boundaries you do not own (TLC, S3); run your own code for
  real in tests.
- Small, reviewed increments with tests kept a large project manageable.

**Future improvements:**
- Build Docker images in CI and scan them for vulnerabilities; publish them
  to a registry and tag releases.
- Automatic rollback when the post-deployment health check fails.
- Scheduled backups of RustFS and Gold with a tested restore.
- Support months before 2025 with a versioned schema.
- Authentication for the dashboard if it is ever exposed beyond the tunnel.
- Alerts on failed runs and on unusual rejection rates.

## Likely questions

| Question | Short answer |
|---|---|
| Why DuckDB and not PostgreSQL? | analytical queries on one file, reads Parquet on S3 directly, no server to run; enough for one VM |
| Why keep duplicates? | there is no trip ID, so identical rows can be real trips; removing them would undercount |
| What happens if TLC republishes a month with different data? | ingestion refuses it (different SHA-256) and leaves the published data untouched for manual review |
| How do you know Gold is correct? | dbt reconciliation tests compare every mart with Silver row counts and sums on every build |
| What if a deployment breaks something? | CI blocks bad code before deploy; rollback redeploys the previous commit; data is outside the containers |
| How long does a month take end to end? | about 4–5 minutes for January: ingestion and transform, then a dbt build of about 30 seconds |

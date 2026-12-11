# CityFlow Analytics

Portable Data Engineering and Analytics Platform.

A learning data engineering project: from open NYC taxi data to a reproducible
data platform that runs on a laptop, on a Proxmox homelab and on a public cloud
VM with the same code.

## Contents

- [Project overview](#project-overview)
- [Business objectives](#business-objectives)
- [Data source](#data-source)
- [Technology stack](#technology-stack)
- [Architecture overview](#architecture-overview)
- [Repository structure](#repository-structure)
- [Getting started](#getting-started): prerequisites, installation, environment
  configuration, sample data, object storage
- [Data pipeline](#data-pipeline): ingestion, transform, Gold, Dagster
- [Dashboard](#dashboard)
- [Testing](#testing): code quality checks, tests and coverage
- [Continuous integration checks](#continuous-integration-checks)
- [Deployment](#deployment)
- [Troubleshooting](#troubleshooting)
- [Known limitations](#known-limitations)
- [Initial findings (January 2025)](#initial-findings-january-2025)
- [Documentation](#documentation)

## Project overview

CityFlow builds the full data engineering cycle on a real public dataset:
ingestion, layered storage, data quality rules, an analytical model,
orchestration, a dashboard, CI/CD and deployment. Environments differ only in
configuration and secrets, not in business logic.

Each month of NYC Yellow Taxi trips goes through the same steps: it is
downloaded and validated (Raw), kept unchanged with lineage (Bronze), cleaned
and split into accepted (Silver) and rejected (Quarantine) trips, aggregated
into analytical marts (Gold), and shown in a dashboard. Every step can be
rerun safely and gives the same result.

## Business objectives

The platform answers operational questions about yellow taxi demand and fares
for a chosen period, pickup and drop-off zone and payment type:

- **Demand:** how many trips there are per day, per hour and per weekday, and
  which pickup and drop-off zones are busiest.
- **Revenue indicators:** total amount charged, average fare, fare by trip
  distance, and how payment types (card, cash, Flex Fare) compare.
- **Trip profile:** average distance and duration, and the average tip on card
  trips.
- **Data quality:** how many rows each month were rejected, by which rule, and
  when Gold was last built, so every number on the dashboard can be trusted
  and traced back to its source file.

Every metric is defined once, with its SQL, unit and limitations, in
[`docs/kpi_dictionary.md`](docs/kpi_dictionary.md).

## Data source

- **Dataset:** NYC TLC Yellow Taxi Trip Records, published by the New York City
  Taxi and Limousine Commission (TLC):
  https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- **Period:** January 2025 onward, one Parquet file per month.
- **Zone names:** `taxi_zone_lookup.csv`, a separate file from TLC, kept as a
  dbt seed in `dbt/seeds/`.
- **Column meanings:** the Yellow Trips Data Dictionary:
  https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf

Raw data is not stored in Git. In the platform it is kept in S3-compatible
object storage; for local exploration it is downloaded into `data/raw/`.

## Technology stack

| Area | Tools |
|---|---|
| Language and environment | Python 3.13, uv |
| Data processing | Polars, Parquet |
| Object storage | RustFS (S3-compatible), boto3 |
| Analytics and modeling | DuckDB, dbt (dbt-duckdb) |
| Orchestration | Dagster |
| Dashboard | Streamlit, Plotly |
| Deployment | Docker, Docker Compose |
| Git and CI/CD | Forgejo, Forgejo Actions, self-hosted runner `cityflow-ci` |
| Code quality | Ruff (lint and format), mypy |
| Tests | pytest, pytest-cov, moto (in-memory S3) |
| Shell script checks | ShellCheck |
| Compose configuration checks | Docker Compose CLI |
| Secret scanning | Gitleaks |
| Dependency vulnerability scanning | pip-audit |

## Architecture overview

```mermaid
flowchart LR
    TLC["NYC TLC<br/>monthly Parquet"] -->|"ingestion:<br/>download, validate"| RAW

    subgraph RustFS["RustFS (S3-compatible object storage)"]
        RAW["raw/"] -->|"transform<br/>(Polars)"| BRONZE["bronze/"]
        BRONZE --> SILVER["silver/<br/>accepted trips"]
        BRONZE --> QUARANTINE["quarantine/<br/>rejected trips"]
    end

    SILVER -->|"dbt build<br/>(DuckDB httpfs)"| GOLD[("Gold<br/>cityflow.duckdb")]
    GOLD -->|"read-only"| DASHBOARD["Streamlit<br/>dashboard"]

    DAGSTER{{"Dagster<br/>monthly partitions,<br/>weekly schedule"}} -.->|runs| RAW
    DAGSTER -.->|runs| BRONZE
    DAGSTER -.->|runs| GOLD
```

- **Raw** keeps each source file exactly as published by TLC, with a
  `manifest.json` (SHA-256, size, status). A file that breaks the raw data
  contract is never uploaded.
- **Bronze** keeps every source row unchanged and adds lineage columns.
- **Silver** holds accepted trips with money in cents, derived date, hour and
  duration, and flags; **Quarantine** holds rejected rows with every reason.
- **Gold** is a DuckDB file built by dbt from Silver: a trip fact table,
  dimensions, daily, hourly and zone marts, and pipeline status tables.
- **Dagster** runs the steps per month (Raw → Bronze/Silver/Quarantine → Gold),
  one run at a time, with reruns and backfills.

Every layer lives in one bucket under
`<layer>/nyc_tlc/yellow_taxi/year=<YYYY>/month=<MM>/`. Details are in
[`docs/medallion.md`](docs/medallion.md) and
[`docs/orchestration.md`](docs/orchestration.md).

## Repository structure

```
.
├── src/cityflow/            Python package
│   ├── ingestion/           download, validate, publish a month to Raw (CLI)
│   ├── transform/           Raw → Bronze, Silver, Quarantine; quality rules (CLI)
│   ├── storage/             S3StorageAdapter: the only code that talks to S3
│   ├── gold/                small Silver fixture for Gold tests and CI
│   ├── dashboard/           Streamlit app: pages, queries, charts, KPIs
│   ├── build_manifest.py    SHA-256 helper and source manifest
│   └── profile_data.py      standalone profiling of a local Parquet file
├── orchestration/           Dagster assets, partitions, schedule, dagster.yaml
├── dbt/                     dbt project: staging, intermediate, marts, seeds, tests
├── tests/
│   ├── unit/                one test file per module
│   └── integration/         whole pipeline on moto S3, real dbt, RustFS, Gitleaks
├── docs/                    runbooks, data contracts, KPI dictionary, screenshots
├── infra/
│   ├── docker/              dashboard Dockerfile
│   └── scripts/             deploy, Compose check, dependency audit, Gitleaks
├── .forgejo/workflows/      CI/CD and weekly Gitleaks history scan
├── Dockerfile               Dagster image (webserver and daemon)
├── compose.yaml             RustFS, Dagster and dashboard services
├── pyproject.toml           dependencies and tool settings (Ruff, mypy, pytest)
├── uv.lock                  exact dependency versions
└── .env.example             every environment variable, without values
```

## Getting started

### Prerequisites

- Git.
- uv (https://docs.astral.sh/uv/getting-started/installation/). uv installs the
  required Python version itself, so a global Python is not needed.
- Docker with the Compose plugin, to run RustFS, Dagster and the dashboard as
  containers.
- Optional: SSH access to the CityFlow dev VM, to use its RustFS instead of a
  local one.

### 1. Installation

Clone the repository and create the environment from the project folder:

```
git clone <repository-url> cityflow
cd cityflow
uv sync --locked
```

Check that `uv.lock` matches `pyproject.toml` with `uv lock --check`.
After intentionally changing dependencies in `pyproject.toml`, run `uv lock`
locally and commit both files together. CI checks the lockfile and installs
dependencies with `uv sync --locked`; it fails if the lockfile is missing or
outdated instead of updating it.

### 2. Environment configuration

Copy the example file and fill in the empty values. Never commit `.env`; Git
ignores it.

```
cp .env.example .env
```

| Variable | Used by | Meaning |
|---|---|---|
| `S3_ENDPOINT_URL` | ingestion, transform, dbt `rustfs` target, Dagster (local) | S3 API address, `http://127.0.0.1:9000` through the tunnel or local RustFS |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | the same | personal keys from the RustFS admin |
| `S3_BUCKET` | the same | bucket for all layers, for example `cityflow-dev` |
| `RUSTFS_ACCESS_KEY`, `RUSTFS_SECRET_KEY` | Compose `rustfs` service | RustFS root credentials; required, unique per environment |
| `CITYFLOW_DATA_DIR` | Compose | host folder for RustFS data, Dagster history and the Gold file |
| `RUSTFS_*`, `DAGSTER_*`, `DASHBOARD_*` (`_BIND_IP`, `_PORT`) | Compose | where each service listens; `127.0.0.1` by default |
| `CITYFLOW_DUCKDB_PATH` | dbt, Dagster, dashboard (optional) | Gold DuckDB file; default `dbt/cityflow.duckdb` |
| `DAGSTER_HOME` | `dagster dev` | absolute path of `orchestration/`; set in the shell, not in `.env` |

`.env` is not loaded automatically by `uv run`. Pass it to every command that
uses the S3 client: `uv run --env-file .env ...`. The comments in
[`.env.example`](.env.example) explain each value.

### 3. Sample data and profiling (optional)

Download January 2025 into `data/raw/` to explore it locally. The pipeline
itself downloads from TLC and does not need this step.

**Linux and macOS:**

```
mkdir -p data/raw && cd data/raw
curl -LO https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet
curl -LO https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv
cd ../..
```

**Windows PowerShell** (here `curl` is a different command, so use `curl.exe`):

```
New-Item -ItemType Directory -Force data/raw; cd data/raw
curl.exe -LO https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet
curl.exe -LO https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv
cd ../..
```

The expected SHA-256 of the trip file is recorded in `docs/source_manifest.json`.
From the project root, run the profiling, data quality checks and business
questions:

```
uv run --locked python src/cityflow/profile_data.py
```

### 4. Object storage (RustFS)

Use either a local RustFS or the one on the dev VM.

**Local RustFS (Docker).** With `RUSTFS_ACCESS_KEY` and `RUSTFS_SECRET_KEY`
set in `.env`:

```
docker compose up -d rustfs
docker compose ps rustfs
```

Open the console at http://127.0.0.1:9001, log in with the `RUSTFS_*` keys,
create the bucket named in `S3_BUCKET` and an access key for `S3_ACCESS_KEY`
and `S3_SECRET_KEY`. Data is kept in `CITYFLOW_DATA_DIR/rustfs`.

**RustFS on the dev VM.** It is reachable only through an SSH tunnel. Port 9000
is the S3 API; port 9001 is the web UI at http://127.0.0.1:9001 (log in with
your keys):

```
ssh -L 9000:127.0.0.1:9000 -L 9001:127.0.0.1:9001 <user>@cityflow-dev
```

Keep the tunnel open while the pipeline commands below run.

## Data pipeline

The pipeline can be run step by step from the command line (sections 5–7) or
by Dagster (section 8). Both run the same code.

### 5. Ingestion

With RustFS reachable and `S3_BUCKET`, `S3_ENDPOINT_URL`, `S3_ACCESS_KEY` and
`S3_SECRET_KEY` set in `.env`, one command downloads, validates and publishes a
month of Yellow Taxi data to the Raw layer:

```
uv run --locked --env-file .env python -m cityflow.ingestion --month 2025-01
```

January 2025 is published to
`raw/nyc_tlc/yellow_taxi/year=2025/month=01/yellow_tripdata_2025-01.parquet`
with a `manifest.json` beside it. Running the command again reports the month
as `skipped`. A failure logs the failed stage and exits with code 1. See the
[ingestion runbook](docs/ingestion.md) for configuration, object naming, reruns
and failure recovery.

### 6. Transform (Bronze, Silver, Quarantine)

Ingest the month first (section 5). Then, with the same `.env`, one command
builds and publishes the Bronze, Silver and Quarantine layers for the month:

```
uv run --locked --env-file .env python -m cityflow.transform --month 2025-01
```

The command reads the published Raw file from storage and never downloads from
TLC. It checks that the Raw manifest is `published`, that the file matches its
SHA-256 and that the required columns are present. It then writes the three
layers as local Parquet files, streaming, and checks that
`accepted + rejected = input` before anything is uploaded.

For January 2025 it publishes, in this order:

| Layer | Object | Contents |
|---|---|---|
| Bronze | `bronze/nyc_tlc/yellow_taxi/year=2025/month=01/yellow_tripdata.parquet` | every source row, unchanged, plus lineage columns |
| Quarantine | `quarantine/.../year=2025/month=01/yellow_tripdata.parquet` | rejected rows with all their `reject_reasons` |
| Silver | `silver/.../year=2025/month=01/yellow_tripdata.parquet` | accepted rows, money in cents, pickup date and hour, trip duration, flags |

Each object has a `manifest.json` beside it, and `quality_summary.json` (input,
accepted and rejected rows, per-rule and per-flag counts) sits next to Silver.
Silver is published last, so its `published` manifest means the whole month is
done. On success the log ends with a line such as
`Transform of 2025-01 finished: <n> input, <n> accepted, <n> rejected rows`.

**Reruns.** Running the command again rebuilds the month from the same Raw file
and overwrites the layers, giving the same rows and counts. Any other object in
a layer's month folder, for example a file from an older run, is removed. An
interrupted run leaves a `pending` manifest, and the next run redoes it.

**Failures.** The log names the failed stage and the command exits with code 1:

| Stage | Cause |
|---|---|
| `config` | an `S3_*` variable is missing |
| `input` | the month is not ingested, its Raw manifest is still `pending`, the file does not match its manifest, or it breaks the raw data contract |
| `transform` | writing the layers failed, or the row counts do not add up |
| `publish` | an uploaded object does not match its local file |
| `storage` | any other storage error (download or upload) |

An invalid `--month` exits with code 2. Nothing is uploaded when `input` or
`transform` fails.

**January 2025 result.** 3,475,226 input rows, 3,251,195 accepted and 224,031
rejected, the same as the profiling baseline below ("Initial findings"). The
additional rules (missing or non-finite values, invalid location IDs) found no
rows in January. The run took about 4 minutes with a peak of about 2 GB of
memory, measured on a development machine through the SSH tunnel. The full
summary is in
[`docs/examples/quality_summary_2025-01.json`](docs/examples/quality_summary_2025-01.json),
and the comparison with the baseline in `docs/medallion.md` (section 7.6).

Schemas, quality rules, units, the time zone assumption and paths are in
[`docs/medallion.md`](docs/medallion.md).

### 7. Gold marts (dbt and DuckDB)

Transform the month first (section 6). Then build the Gold marts from Silver
in RustFS (replace `<bucket>` with `S3_BUCKET`):

```
CITYFLOW_SILVER_ROOT=s3://<bucket>/silver/nyc_tlc/yellow_taxi \
  uv run --env-file .env dbt build --target rustfs --project-dir dbt --profiles-dir dbt
```

dbt reads Silver directly from RustFS and writes its tables to
`dbt/cityflow.duckdb`: `mart_daily_trips` (per pickup date),
`mart_hourly_demand` (per date and hour), `mart_pickup_zone_daily` (per date
and pickup zone) and `fct_trips` (one row per trip, for the dashboard). It
also copies the Silver manifests and quality summaries into three pipeline
status tables (`pipeline_months`, `pipeline_rule_counts`, `gold_build`) for
the dashboard's status page. Every build replaces them from all months in
`source_months` (default `["2025-01"]`). Open the file read-only to query
them; no RustFS access is needed for that.

The build also runs the dbt data tests (`not_null`, `unique`,
`accepted_values`, `relationships` and singular reconciliation tests) and dbt
unit tests; any failing test fails the build. The same build runs on a small
fixture without RustFS or credentials, which is what the tests and CI use. For
January and February 2025 the build passed all 110 checks it had then in about
16 seconds, and the tables reconcile exactly with Silver (6,556,228 trips).
Before `fct_trips`, January alone took about 30 seconds with a peak of about
400 MB of memory.

Configuration, commands for the fixture, other months, example queries and
the measured run are in [`docs/gold.md`](docs/gold.md); every metric is defined
in [`docs/kpi_dictionary.md`](docs/kpi_dictionary.md).

### 8. Orchestration (Dagster)

Dagster runs the same steps as sections 5–7 as assets with monthly partitions:
`raw_trips` (ingestion), `medallion_layers` (Bronze, Silver, Quarantine) and
`gold_marts` (dbt). Only one run executes at a time, and a weekly schedule
picks up the newest month once TLC publishes it.

**On a development machine**, with RustFS reachable and `.env` filled in
(`dagster dev` loads `.env` by itself):

```powershell
$env:DAGSTER_HOME = "$PWD\orchestration"
uv run dagster dev
```

In Bash: `DAGSTER_HOME="$PWD/orchestration" uv run dagster dev`. Open
http://127.0.0.1:3000, pick a month in the partition list and materialize all
assets.

**In Docker**, next to RustFS (the services are in the `orchestration`
profile):

```
docker compose --profile orchestration up -d --build dagster-webserver dagster-daemon
docker compose --profile orchestration ps
```

The run history is kept in `CITYFLOW_DATA_DIR/dagster` and the Gold file in
`CITYFLOW_DATA_DIR/gold`. Running a month, backfills, the schedule, failed
runs and safe retries are in the operator runbook,
[`docs/orchestration.md`](docs/orchestration.md) (section 10).

## Dashboard

Build the Gold marts first (section 7 or 8). Then start the dashboard:

```
uv run streamlit run src/cityflow/dashboard/app.py
```

Open http://localhost:8501. The dashboard reads only the Gold DuckDB file:
`CITYFLOW_DUCKDB_PATH` if set, otherwise `dbt/cityflow.duckdb`. It shows the
period Gold covers, or a message when Gold is missing, being rebuilt or out of
date. It has two pages: **Trips** (KPIs and charts with filters) and
**Pipeline status** (the last successful Gold build and the quality of each
month).

![Trips page of the dashboard](docs/images/dashboard-trips.png)

In Docker, next to the Dagster services, with Gold mounted read-only:

```
docker compose --profile dashboard up -d --build dashboard
```

It listens on `127.0.0.1:8501`; on the VM, open it through
`ssh -L 8501:127.0.0.1:8501 <user>@cityflow-dev`. Data access, caching, the
messages, the Docker service and more screenshots are in
[`docs/dashboard.md`](docs/dashboard.md).

## Testing

### Code quality checks

Ruff lints and formats the Python code, and mypy checks types. All settings
live in `pyproject.toml`: `[tool.ruff]` (line length 100, shared by the linter
and the formatter), `[tool.ruff.format]`, `[tool.ruff.lint]` (Ruff's default
rules plus the flake8-bandit `S` security rules) and `[tool.mypy]`.

Run these checks before opening a pull request:

```bash
uv sync --locked              # install exactly the versions pinned in uv.lock
uv run ruff check .           # lint
uv run ruff format --check .  # fails if any file would be reformatted
uv run mypy                   # type checks
```

To fix what the checks report:

```bash
uv run ruff format .          # rewrite files in the project's format
uv run ruff check --fix .     # apply Ruff's safe lint fixes
```

Each check exits with a non-zero code on failure, so a script or CI job that
runs it stops there.

### Tests and coverage

Install development dependencies with `uv sync --locked`, then run:

```bash
uv run pytest -q                                   # all tests except RustFS
uv run pytest tests/unit -q --no-cov               # unit tests only, fast
uv run pytest tests/integration -q --no-cov        # integration tests only
```

Tests use small synthetic datasets and temporary files; downloaded taxi data,
credentials and external services are not required.

- **Unit tests** (`tests/unit/`, one file per module) cover configuration
  loading, the S3 adapter on moto (an in-memory fake S3), quality rule
  boundaries, null, NaN and infinite values, duplicate rows (kept and made
  distinguishable by row ID), invalid rows (sent to Quarantine with every
  reason), the Silver and Gold transformations and the dashboard's data
  access, KPIs and charts.
- **Integration tests** (`tests/integration/`) run the real Dagster assets
  and real dbt on a fake TLC server and moto S3, so a few made-up trips go
  through the whole pipeline from Raw to Gold. They also cover reruns,
  backfills, failed and retried Gold builds, rebuilding Gold twice without
  duplicates, and the Gitleaks rules.

Tests against a real RustFS are marked `rustfs` and are not part of the
default run; CI runs them against a temporary RustFS started inside the job.
With RustFS reachable and `.env` filled in, run them explicitly;
each run works under its own `integration-tests/<random>/` prefix and removes
it afterwards:

```bash
uv run --env-file .env pytest -m rustfs --no-cov
```

Pytest-cov measures statement and branch coverage for the entire `cityflow`
package. Each run prints missing lines and saves `htmlcov/index.html` (browsable
report) and `coverage.xml` (machine-readable report). A combined coverage score
below 80% fails the run.

Forgejo CI runs the same tests and displays a per-file coverage table in the
job summary above the logs (Forgejo 17+ and Runner 13.2+). The table includes
statements, branches, missing coverage and totals. HTML/XML reports are uploaded
as the `coverage` artifact, retained for 14 days, including when tests fail.
Configuration lives in `pyproject.toml` and `.forgejo/workflows/ci.yaml`.

## Continuous integration checks

Every pull request to `main` and every push to `main` runs
[`.forgejo/workflows/ci.yaml`](.forgejo/workflows/ci.yaml) on the self-hosted
`cityflow-ci` runner. A failing check fails the job and blocks deployment.
Besides the code quality checks, unit and integration tests above, it runs the
RustFS tests against a temporary RustFS, and:

### dbt checks

Forgejo CI and the GitHub mirror run full dbt builds against the synthetic
Silver fixture and an empty Silver file. Each build loads the seeds,
builds every model and runs the dbt unit and data tests, including mart-to-Silver
reconciliation. Failures block deployment in Forgejo.

Run the same checks locally:

```bash
uv sync --locked --group ci
bash infra/scripts/check-dbt.sh
```

The script uses temporary local data and DuckDB databases, so no RustFS,
credentials or downloaded taxi data are needed. CI keeps the dbt manifests,
run results, compiled SQL and logs as the `dbt` artifact for 14 days, including
on failure. See [dbt CI checks](docs/ci-cd-setup.md#dbt-checks) for details.

### Shell script checks

ShellCheck checks all `infra/scripts/*.sh` files, including `deploy.sh`.
Install ShellCheck with `brew install shellcheck` on macOS or
`sudo apt-get install shellcheck` on Debian/Ubuntu, then run from the project root:

```bash
shellcheck --severity=style infra/scripts/*.sh
```

See [`docs/ci-cd-setup.md`](docs/ci-cd-setup.md#shell-script-checks-with-shellcheck)
for the CI setup and scope.

### Compose configuration checks

CI validates `compose.yaml` with the Docker Compose CLI's `config --quiet`
command. Run the same check locally with Docker CLI and the Compose plugin
installed:

```bash
bash infra/scripts/check-compose.sh
```

The script supplies test values for all project variables, ignores the local
`.env`, inherited application variables and Compose overrides, and does not
print the resolved configuration. No real secrets or running Docker daemon
are required. This validates configuration only; it does not guarantee that
images can be pulled, containers start, or services become healthy.

See [`docs/ci-cd-setup.md`](docs/ci-cd-setup.md#compose-configuration-checks-with-docker-compose-cli)
for installation and check scope.

### Python dependency audit

CI runs `pip-audit` as a separate step. It checks the exact versions exported
from `uv.lock`, including transitive dependencies and the `dev`/`ci` groups,
for the current Python and platform. Known vulnerabilities or audit errors
fail CI. Ruff's security rules check source code; they do not replace this
dependency audit.

Run the same audit locally:

```bash
uv sync --locked --group ci
bash infra/scripts/audit-dependencies.sh
```

The report lists affected packages, vulnerability IDs (including CVE/GHSA
aliases where available) and fixed versions. The audit requires HTTPS access
to PyPI. See [`docs/ci-cd-setup.md`](docs/ci-cd-setup.md#python-dependency-audit-with-pip-audit)
for details and remediation.

### Secret scanning

CI runs Gitleaks on every commit introduced by a PR to `main` or a push to
`main`. Built-in rules detect private SSH keys and provider/API tokens; project
rules also detect hardcoded passwords and RustFS access/secret keys, including
weak credentials.

The `Gitleaks history` workflow scans all fetched branches and tags every
Monday at 06:00 (`Europe/Chisinau`) and can also be run manually in Actions.
The schedule becomes active once the workflow is merged into the default
branch. Secret values are redacted in logs.

For local installation and scans before committing, see
[`docs/ci-cd-setup.md`](docs/ci-cd-setup.md#secret-scanning-with-gitleaks).

## Deployment

The same `compose.yaml` runs on a laptop, on the Proxmox homelab VM and on a
cloud VM; only `.env` differs. Services are grouped into Compose profiles:

| Service | Profile | Port (bound to `127.0.0.1` by default) |
|---|---|---|
| `rustfs` | default | 9000 (S3 API), 9001 (console) |
| `dagster-webserver`, `dagster-daemon` | `orchestration` | 3000 (Dagster UI) |
| `dashboard` | `dashboard` | 8501 (Streamlit) |

Start everything on one machine:

```
docker compose --profile orchestration --profile dashboard up -d --build
docker compose --profile orchestration --profile dashboard ps
```

`ps` shows each service as `healthy` once its health check passes. RustFS
data, the Dagster run history and the Gold DuckDB file live in bind-mounted
folders under `CITYFLOW_DATA_DIR`, outside the containers, so rebuilding or
recreating the containers keeps them. Never run `docker compose down -v` or
delete `CITYFLOW_DATA_DIR` on a server.

**Continuous deployment.** After CI passes on a push to `main`, `ci.yaml` calls
[`.forgejo/workflows/deploy.yaml`](.forgejo/workflows/deploy.yaml) with the
commit it checked. The deploy job connects to the dev VM over Tailscale SSH,
using a deploy key and a verified host key stored as Forgejo Actions secrets,
and runs `infra/scripts/deploy.sh` for that commit: it builds the images,
updates every service with `docker compose up -d --wait`, waits until all are
healthy, checks that Dagster and Streamlit answer, and checks that the Gold
file and RustFS data are still there. The job runs only when the repository
variable `ENABLE_DEPLOY` is `true`, never for pull requests, and never when CI
fails. Setup of the runner, secrets and variables is in
[`docs/ci-cd-setup.md`](docs/ci-cd-setup.md).

**Rollback.** A failed build leaves the running version untouched; if the new
version does not become healthy, `deploy.sh` redeploys the previous commit by
itself. The job fails in both cases. To go back from a
deployment that succeeded, run **Actions > CityFlow deploy > Run workflow**
with the full hash of the last good commit of `main`, then revert the bad commit on `main`
through a pull request. Data in `CITYFLOW_DATA_DIR` is never touched. Details
are in [`docs/deployment.md`](docs/deployment.md), section 7.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `uv sync` fails on Windows with `Access is denied` on a `.pyd` file | A running Python process (Dagster, Streamlit, Jupyter, an IDE console) has the package loaded. Stop it and run `uv sync --locked` again. |
| Ingestion or transform fails at stage `config` | An `S3_*` variable is missing. Fill in `.env` and pass it with `uv run --env-file .env`. |
| Connection refused on `127.0.0.1:9000` | RustFS is not reachable: open the SSH tunnel, or start the local service with `docker compose up -d rustfs`. |
| `docker compose up` stops with `Set RUSTFS_ACCESS_KEY in .env` | The RustFS root credentials are empty in `.env`. |
| Dagster says `Using temporary directory ... for storage` | `DAGSTER_HOME` is not set in this terminal, so `dagster.yaml` (one run at a time) is ignored. Stop Dagster and set it to the absolute path of `orchestration/`. |
| Dagster cannot bind port 3000 | Another program uses it. Start with `uv run dagster dev --port 3001`. |
| Dashboard: "No Gold data yet" or "Gold is out of date" | Build or rebuild Gold (section 7 or 8). |
| Dashboard: "Gold cannot be opened right now" | Dagster is rebuilding Gold and holds the file. Try again in a minute. |
| Transform of a month before 2025 fails at stage `transform` | See "Known limitations": earlier months lack `cbd_congestion_fee`. |
| Polars crashes with an illegal instruction on an older CPU or VM | Install the compatibility runtime as CI does: `uv sync --locked --group ci` and set `POLARS_FORCE_PKG=compat`. |
| CI fails at `ruff format --check` | Run `uv run ruff format .` and commit the result. |

Stage-by-stage failure recovery is in [`docs/ingestion.md`](docs/ingestion.md)
and [`docs/orchestration.md`](docs/orchestration.md) (sections 6 and 10.5).

## Known limitations

- **Months before January 2025 are not supported.** Silver needs all ten
  money columns, including `cbd_congestion_fee`, which TLC added in January
  2025. Earlier months fail at the `transform` stage.
- **Timestamps are assumed to be New York local time.** TLC publishes them
  without a time zone and does not state one; they are stored unchanged, so
  on the two daylight-saving nights a trip duration can be off by one hour
  (`docs/medallion.md`, section 5).
- **Total amount charged is not revenue.** It can include negative
  adjustments, and cash tips are not recorded at all, so tip metrics cover
  card trips only.
- **Docker images are built on the VM, not in CI.** The CI runner's job
  containers have no Docker daemon; the optional "Build Docker images" step in
  `ci.yaml` builds them once a runner with Docker is available (`CI_DOCKER_BUILD=true`).
- **Duplicate-looking trips are kept.** TLC data has no trip ID, so two
  identical rows may be two real trips; each row gets its own row ID instead
  of being removed.
- **Gold is a single DuckDB file.** Only one writer at a time; the dashboard
  shows a message while Dagster rebuilds it. This suits one VM, not many
  concurrent users.
- **Single-node homelab deployment.** No high availability; RustFS and Gold
  data need their own backups and a tested restore.
- **The bucket and RustFS access keys are created by hand** in the RustFS
  console; nothing creates them automatically.
- **Services listen on `127.0.0.1` without authentication.** Remote access
  goes through SSH or Tailscale only.

## Initial findings (January 2025)

**Data quality**

- 3,475,226 rows, 20 columns, about 59 MB on disk.
- 15.5% of rows (Flex Fare trips) have no passenger count, rate code or
  surcharge data.
- 224,031 rows (6.45%) have quality problems, such as zero or negative fares,
  zero distance, trips longer than 5 hours or impossible timestamps. They are
  excluded from the metrics below.

**Business metrics** (3,251,195 valid trips)

| Metric | Value |
|---|---|
| Total fare amount | $58,368,192 |
| Average fare per trip | $17.95 |
| Average trip distance | 3.17 miles |
| Average trip duration | 14 min 41 s |
| Busiest hour | 18:00–19:00 (236,387 trips) |
| Top pickup zone | Midtown Center, Manhattan (161,254 trips) |

Total fare amount is a preliminary metric. It is not revenue: tips, taxes,
tolls and surcharges are not included.

Most top pickup and dropoff zones are in Manhattan; JFK Airport is the
fourth busiest pickup zone. Demand is lowest at 04:00 and peaks in the
evening rush hour.

## Documentation

Start here:

- [`docs/architecture.md`](docs/architecture.md): components, where they run,
  code structure and technology choices, with the platform diagram.
- [`docs/data-pipeline.md`](docs/data-pipeline.md): the Raw, Bronze, Silver
  and Gold flow, how data problems are handled, and the Dagster workflow.
- [`docs/data-model.md`](docs/data-model.md): Gold tables, keys,
  relationships, dbt lineage and data quality tests.
- [`docs/deployment.md`](docs/deployment.md): environments, the CI/CD
  workflow, secrets, persistent data, verification and rollback.
- [`docs/testing.md`](docs/testing.md): test strategy, what each test covers
  and how to run it.
- [`docs/user-guide.md`](docs/user-guide.md): using the dashboard and reading
  its numbers correctly.
- [`docs/demo.md`](docs/demo.md): the 10–15 minute project demonstration plan.

Reference and runbooks:

- [`docs/dataset.md`](docs/dataset.md): what the dataset is, its volume,
  entities, columns, business metrics and known limitations.
- [`docs/data_quality_findings.md`](docs/data_quality_findings.md): data
  quality problems found in January 2025, with counts, examples and handling.
- [`docs/source_manifest.json`](docs/source_manifest.json): URL, size and
  SHA-256 of the downloaded source file.
- [`docs/ingestion.md`](docs/ingestion.md): ingestion runbook, covering
  configuration, execution, object naming, reruns and failure recovery, with a
  [sample manifest](docs/examples/ingestion_manifest_2025-01.json).
- [`docs/raw_data_contract.md`](docs/raw_data_contract.md): checks a raw file
  must pass before publication.
- [`docs/medallion.md`](docs/medallion.md): Bronze, Silver and Quarantine
  schemas, quality rules, money units, time zone assumption, storage paths,
  reruns, the quality summary, and the January 2025 result with runtime and
  memory, with a
  [sample quality summary](docs/examples/quality_summary_2025-01.json).
- [`docs/gold.md`](docs/gold.md): Gold runbook, covering the dbt models,
  configuration, tests, reading Silver from RustFS, the output interface,
  commands, example queries and the January 2025 build.
- [`docs/kpi_dictionary.md`](docs/kpi_dictionary.md): every Gold metric, with
  its SQL, unit, grain, rounding and limitations.
- [`docs/orchestration.md`](docs/orchestration.md): the Dagster asset graph,
  monthly partitions, reruns, backfills, the schedule, run metadata and the
  operator runbook.
- [`docs/dashboard.md`](docs/dashboard.md): the Streamlit dashboard, covering
  how to run it, what it reads, data access, caching, its messages, the
  pipeline status page and the Docker service.
- [`docs/ci-cd-setup.md`](docs/ci-cd-setup.md): the Forgejo runner, CI checks,
  secret scanning and how deployment is enabled.

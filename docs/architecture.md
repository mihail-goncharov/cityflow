# Architecture

How the CityFlow platform is put together: its components, where they run, how
data and control flow between them, and why each technology was chosen. The
detailed behaviour of each part is in the documents linked from each section.

## 1. High-level platform architecture

```mermaid
flowchart TB
    TLC["NYC TLC CloudFront<br/>monthly Parquet files"]

    subgraph DEV["Developer machine"]
        CODE["Git checkout<br/>uv environment"]
        CLI["CLIs: ingestion, transform,<br/>dbt build, dagster dev"]
    end

    subgraph FORGEJO["Forgejo"]
        REPO["Repository<br/>main + pull requests"]
        ACTIONS["Forgejo Actions"]
    end

    subgraph CI["CI runner VM (cityflow-ci)"]
        JOB["CI job: Ruff, mypy, pytest,<br/>dbt tests, Gitleaks, pip-audit"]
    end

    subgraph VM["CityFlow VM (Docker Compose)"]
        RUSTFS[("RustFS<br/>S3 bucket:<br/>raw, bronze, silver, quarantine")]
        DAGSTER["Dagster<br/>webserver + daemon"]
        GOLD[("Gold<br/>cityflow.duckdb")]
        DASH["Streamlit dashboard"]
        DATA[/"CITYFLOW_DATA_DIR<br/>persistent host folders"/]
    end

    CODE -->|push, pull request| REPO
    REPO --> ACTIONS --> JOB
    JOB -->|"green on main:<br/>SSH deploy"| VM

    TLC -->|HTTPS download| DAGSTER
    TLC -->|HTTPS download| CLI
    DAGSTER <-->|S3 API| RUSTFS
    CLI <-->|"S3 API through<br/>SSH tunnel"| RUSTFS
    DAGSTER -->|dbt build| GOLD
    GOLD -->|read-only| DASH
    RUSTFS -.-> DATA
    GOLD -.-> DATA
```

| Component | Runs where | Role |
|---|---|---|
| RustFS | Compose service `rustfs` | S3-compatible object storage for every file layer; the only shared state between pipeline steps |
| Python package `cityflow` | CLIs, Dagster containers, tests | Ingestion, transform, quality rules, storage adapter, dashboard |
| dbt + DuckDB | inside the Dagster run, or `dbt build` by hand | Builds the Gold tables from Silver and runs the data tests |
| Dagster | Compose services `dagster-webserver`, `dagster-daemon` | Runs the steps per month, schedules new months, keeps run history |
| Streamlit | Compose service `dashboard` | Reads Gold read-only and shows KPIs, charts and pipeline status |
| Forgejo Actions | self-hosted runner `cityflow-ci` | Runs every check on pull requests and pushes; deploys `main` |

All services listen on `127.0.0.1` by default. Remote access goes through an SSH
tunnel or Tailscale, never a public port.

## 2. Data layers

The pipeline follows the medallion pattern. Each layer is written by exactly one
step and read by the next one.

| Layer | Stored in | Written by | Contents |
|---|---|---|---|
| Raw | RustFS `raw/` | ingestion | the TLC file byte for byte, with `manifest.json` (SHA-256, size, status) |
| Bronze | RustFS `bronze/` | transform | every source row, unchanged, plus lineage columns |
| Silver | RustFS `silver/` | transform | accepted trips: money in cents, date, hour, duration, flags |
| Quarantine | RustFS `quarantine/` | transform | rejected rows with every reject reason |
| Gold | DuckDB file | dbt | trip fact table, dimensions, marts, pipeline status |

Every object path is
`<layer>/nyc_tlc/yellow_taxi/year=<YYYY>/month=<MM>/<file>`, so one month is
one folder per layer and can be rebuilt on its own. The flow, the rules and the
rerun behaviour are in [`data-pipeline.md`](data-pipeline.md); the Gold tables
are in [`data-model.md`](data-model.md).

## 3. Code structure

```mermaid
flowchart LR
    subgraph ENTRY["Entry points"]
        ICLI["python -m cityflow.ingestion"]
        TCLI["python -m cityflow.transform"]
        ASSETS["orchestration/assets.py<br/>(Dagster)"]
        APP["dashboard/app.py<br/>(Streamlit)"]
    end

    subgraph LIB["Library (src/cityflow)"]
        ING["ingestion.pipeline<br/>download → validate → publish"]
        TR["transform.pipeline<br/>bronze, rules, split, silver"]
        ADAPTER["storage.S3StorageAdapter"]
        DQ["dashboard.queries"]
    end

    ICLI --> ING
    TCLI --> TR
    ASSETS --> ING
    ASSETS --> TR
    ASSETS -->|dagster-dbt| DBT["dbt project"]
    ING --> ADAPTER
    TR --> ADAPTER
    ADAPTER -->|boto3| S3[("RustFS")]
    APP --> DQ -->|duckdb, read-only| GOLD[("Gold")]
    DBT --> GOLD
```

- **One seam to storage.** Only `S3StorageAdapter` talks to S3, and it turns
  every boto3 error into one `StorageError`. Tests replace it with moto.
- **CLIs and Dagster share the library.** The Dagster assets call
  `ingest_month` and `transform_month` directly, so a month processed by hand
  and by Dagster gives the same objects.
- **The dashboard never touches RustFS.** It reads only the Gold file, so it
  keeps working when storage is unreachable.

## 4. Technology choices

| Choice | Why | Alternative not chosen |
|---|---|---|
| Polars | fast, streaming Parquet processing of a 3.5 million row month in about 2 GB of memory | pandas: loads everything into memory |
| RustFS | S3-compatible, self-hosted, one container; the same code works against AWS S3 | local files: not shared between machines |
| DuckDB | an analytical database in one file, reads Parquet from S3 directly | PostgreSQL: a server to run and load |
| dbt | SQL models with lineage, data tests and unit tests in one tool | hand-written SQL scripts: no tests or dependency order |
| Dagster | asset-based, monthly partitions, backfills, schedules, run history | cron: no partitions, retries or UI |
| Streamlit | a dashboard in Python, next to the rest of the code | Superset or Metabase: another server to run |
| uv | one lockfile, reproducible environments, manages the Python version | pip + venv: no lockfile |
| Forgejo Actions | self-hosted next to the repository, GitHub Actions syntax | external CI: data and secrets leave the homelab |

## 5. Cross-cutting rules

- **Idempotent steps.** Every step can be rerun for a month and gives the same
  result; manifests record what was published and with which SHA-256.
- **Validate before publish.** A file that fails a check is never uploaded;
  Silver is published last, so a published Silver manifest means the whole
  month is done.
- **Secrets only in the environment.** Credentials come from `.env` locally
  and from Forgejo secrets in CI; Gitleaks checks every commit.
- **One run at a time.** Dagster's run queue allows one run, so two runs never
  write the same month or the Gold file together.

## Related documents

- [`data-pipeline.md`](data-pipeline.md): the flow from Raw to Gold and Dagster.
- [`data-model.md`](data-model.md): Gold tables and their relationships.
- [`deployment.md`](deployment.md): CI/CD, environments and rollback.
- [`testing.md`](testing.md): test strategy and how to run it.
- [`user-guide.md`](user-guide.md): using the dashboard.

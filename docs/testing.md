# Testing

How CityFlow is tested: what each kind of test covers, what it replaces with
fakes, how to run it locally and how CI runs it.

## 1. Test strategy

```mermaid
flowchart TB
    subgraph STATIC["Static checks (seconds)"]
        RUFF["Ruff lint + format"]
        MYPY["mypy"]
        SEC["Gitleaks, pip-audit, ShellCheck"]
    end
    subgraph UNIT["Unit tests: tests/unit (one file per module)"]
        U1["pure functions on tiny DataFrames"]
        U2["S3 adapter on moto"]
        U3["HTTP via httpx.MockTransport"]
    end
    subgraph INTEG["Integration tests: tests/integration"]
        I1["whole pipeline: fake TLC, moto S3,<br/>real Dagster assets, real dbt + DuckDB"]
        I2["dbt build: 114 data tests + 12 unit tests"]
    end
    subgraph ONDEMAND["Real RustFS: -m rustfs"]
        R1["publish to a real RustFS<br/>(temporary one in CI)"]
    end
    STATIC --> UNIT --> INTEG -.-> ONDEMAND
```

Principles:

- **Small, deterministic data.** Tests build their own rows (a few trips per
  month, a 9-trip Gold fixture); nothing downloads the real dataset.
- **No credentials, no network.** S3 is moto (in-memory), TLC is an
  `httpx.MockTransport`, DuckDB files go to `tmp_path`.
- **Real code at the boundaries we own.** Integration tests run the real
  Dagster assets and the real `dbt build`; only TLC and S3 are fakes.

## 2. Running the tests

```bash
uv sync --locked
uv run pytest -q                              # everything except RustFS, with coverage
uv run pytest tests/unit -q --no-cov          # unit tests only
uv run pytest tests/integration -q --no-cov   # integration tests only
uv run pytest tests/unit/test_rules.py        # one file
uv run pytest tests/unit/test_rules.py::test_missing_number_rules_flag_only_null  # one test
uv run --env-file .env pytest -m rustfs --no-cov  # against a real RustFS
```

The full run takes about 8 minutes on a laptop, most of it in the integration
tests that run dbt. On a CPU without the instructions standard Polars needs,
install the `ci` group and set `POLARS_FORCE_PKG=compat`, as CI does.

## 3. What the unit tests cover

| Area | Test files | Examples |
|---|---|---|
| Configuration loading | `test_s3_adapter.py`, `test_main.py`, `test_transform_main.py`, `test_dashboard_config.py`, `test_orchestration_config.py` | `create_s3_client` reads the three `S3_*` variables; a missing one fails at stage `config` and names the variable; the dashboard's DuckDB path default and override |
| Storage adapter (mocked) | `test_s3_adapter.py` | upload, download, list, delete, conditional write; every boto3 error becomes `StorageError` |
| Ingestion | `test_download.py`, `test_validate.py`, `test_publish.py`, `test_manifest.py`, `test_pipeline.py` | retries on 5xx only; each raw contract check; every row of the rerun and recovery tables |
| Transformations | `test_bronze.py`, `test_silver.py`, `test_split.py`, `test_transform_month.py`, `test_write_layer_files.py` | lineage columns, cents conversion, derived columns, publish order, `accepted + rejected = input` |
| Null values | `test_rules.py`, `test_split.py`, `test_silver.py` | null, NaN and infinite values each get their own reason; Flex Fare nulls are kept |
| Duplicate records | `test_bronze.py`, `test_split.py`, `test_write_layer_files.py`, `test_gold_fixture.py` | identical rows are kept and get different `source_row_id`s; reruns give the same rows |
| Invalid records | `test_rules.py`, `test_split.py`, `test_validate.py` | every rule on both sides of its boundary; rejected rows carry every reason; a broken raw file is never published |
| Dashboard data access | `test_dashboard_data.py`, `test_dashboard_queries.py`, `test_dashboard_chart_queries.py`, `test_dashboard_kpis.py`, `test_dashboard_status.py` | queries on a small Gold file; filters; missing, locked or outdated Gold gives a message |
| Dagster | `test_orchestration_*.py` | definitions load, partitions, schedule decisions, run metadata |

## 4. What the integration tests cover

| Test file | What runs for real | Checks |
|---|---|---|
| `test_pipeline_reruns.py` | Dagster assets, ingestion, transform, dbt, DuckDB | a month goes from Raw to Gold; reruns change nothing; a two-month backfill leaves other months alone; a failed Gold build is retried |
| `test_gold_marts_asset.py` | the `gold_marts` asset with dbt | marts built from published Silver; failure at stage `dbt` |
| `test_gold_rebuild.py` | `dbt build` on the fixture | building twice gives identical marts and no duplicate keys |
| `test_rustfs_publish.py` (`-m rustfs`) | a real RustFS | publish twice gives one object and `skipped`; download matches |
| `test_secret_scan.py` | Gitleaks | project rules catch weak RustFS keys and passwords; default rules still work |

**Isolation.** Every pipeline test gets its own moto bucket and `tmp_path`
DuckDB file. The RustFS test writes only under
`integration-tests/<random>/` and deletes it afterwards, so it never touches
the real `raw/` data.

## 5. dbt data quality tests

`dbt build` runs `not_null`, `unique`, `accepted_values` and `relationships`
tests, singular SQL tests that reconcile Gold with Silver, and dbt unit tests;
on the fixture that is 114 data tests and 12 unit tests. In the test suite they
run inside `test_gold_rebuild.py` and the pipeline tests. To run them alone:

```bash
work="$(mktemp -d)"   # isolated: fixture, DuckDB file and dbt artifacts
uv run python -m cityflow.gold.fixture "$work"
CITYFLOW_SILVER_ROOT="$work/silver/nyc_tlc/yellow_taxi" \
CITYFLOW_DUCKDB_PATH="$work/cityflow.duckdb" \
  uv run dbt build --project-dir dbt --profiles-dir dbt \
    --target-path "$work/target" --log-path "$work/logs"
```

The last line of the output should be
`Done. PASS=141 WARN=0 ERROR=0 SKIP=0`.

Which test protects what is in [`data-model.md`](data-model.md), section 4.

## 6. Coverage

pytest-cov measures statement and branch coverage of the `cityflow` package on
every run (settings in `pyproject.toml`). It prints missing lines and writes
`htmlcov/index.html` and `coverage.xml`. A total below **80%** fails the run;
the current total is about 98%.

## 7. Tests in CI

`.forgejo/workflows/ci.yaml` (see [`deployment.md`](deployment.md)) runs on
every pull request and push to `main`, each kind of test in its own step so a
failure shows at once which kind failed:

| Step | Command | Isolation |
|---|---|---|
| Lint and format check | `ruff check .`, `ruff format --check .` | — |
| Type check | `mypy` | — |
| Unit tests | `pytest tests/unit --cov-fail-under=0` | moto, mock HTTP, `tmp_path` |
| Integration tests and coverage gate | `pytest tests/integration --cov-append` | moto bucket and DuckDB file per test |
| dbt checks | `bash infra/scripts/check-dbt.sh`: `dbt build` on the Silver fixture and on an empty Silver file | fixtures and DuckDB files in a temporary folder; reports kept as the `dbt` artifact |
| RustFS tests | `pytest -m rustfs` | a RustFS binary started in the job on `127.0.0.1`, empty data folder, keys generated for the run, bucket `cityflow-ci` |

The unit test step collects coverage without checking it; the integration
step appends to it and applies the 80% gate to the combined total. The
coverage table appears in the job summary, and the HTML and XML reports are
uploaded as the `coverage` artifact for 14 days. Any failing step fails the
job and blocks deployment.

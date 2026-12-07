# Orchestration: Dagster pipeline, monthly partitions, reruns and backfills

**Status:** partly implemented for EPIC-06. The asset graph from Raw to the Gold
marts (sections 2 to 4), the monthly partitions and the one-run limit are in
`orchestration/` and were run end to end against RustFS on 2026-12-01
(section 10). Run metadata (section 8) is in place: the month tag, the failed
stage and the mart row counts. The rerun and backfill tests (section 9) are
still to do. Sections marked **(to verify)**
depend on Dagster behaviour that has not been checked yet.

Dagster runs the existing stages for one month, or for several selected months,
and records what happened. It adds no business logic: every asset is a thin
wrapper around code that already exists and is already tested
([`ingestion.md`](ingestion.md), [`medallion.md`](medallion.md),
[`gold.md`](gold.md)). This document is the design and, later, the runbook: how
the asset graph and monthly partitions are defined, how a month is passed to
every stage, what happens when a run is repeated or fails, how concurrent runs
are limited, and how an operator diagnoses and retries a failed run.


## 1. Goals and non-goals

| Goal | How this design meets it |
|---|---|
| Run one month through the UI or the CLI | One partition = one month (section 3). |
| Reprocess a month without duplicates | Every stage is already idempotent for one month (section 5). |
| Backfill selected months, leave other months unchanged | Raw to Silver are per-month objects; Gold is rebuilt from all published months (section 4). |
| Retry a failed run safely | Stages can be rerun from the start; published data is never half-replaced (section 6). |
| One active run on the shared VM | Queued run coordinator with a limit of 1 (section 7). |
| See the month and the failed stage in the run | Partition key, tags and asset metadata (section 8). |

Not in scope here: schedules, alerts and the Compose services for the Dagster
UI and daemon (a later EPIC-06 issue), and any change to the ingestion,
transform or dbt logic.


## 2. Asset graph

```
 Python assets (orchestration/assets.py)      dbt models (dbt/, loaded by gold_marts)

             ┌─► bronze/yellow_trips
 raw_trips ──┼─► silver/yellow_trips ──► stg_silver_trips ─┬─────────────► mart_daily_trips
  (month)    └─► quarantine/yellow_trips                   ├─────────────► mart_hourly_demand
                 (month, one step:                         └► int_trips_with_pickup_zone
                  medallion_layers)                             └────────► mart_pickup_zone_daily
                                       taxi_zone_lookup ─► dim_zone ─┘
```

| Dagster function | Asset keys | Partitioned | Wraps | Produces |
|---|---|---|---|---|
| `raw_trips` | `raw_trips` | monthly | `cityflow.ingestion.pipeline.ingest_month` | Raw object and `manifest.json` (outcome `published`, `skipped` or `recovered`) |
| `medallion_layers` | `bronze/yellow_trips`, `silver/yellow_trips`, `quarantine/yellow_trips` | monthly | `cityflow.transform.pipeline.transform_month` | Bronze, Silver, Quarantine and the quality summary for the month |
| `gold_marts` | one per dbt model and seed | no | `dbt build` through `dagster-dbt` | the three marts in the DuckDB file; dbt tests appear as asset checks |

- **Python and dbt meet at one key.** dbt declares Silver as the source
  `silver.yellow_trips`, which `dagster-dbt` names `silver/yellow_trips`; the
  Silver output of `medallion_layers` has exactly that key, so the two graphs
  join without extra wiring. `tests/unit/test_orchestration_dbt.py` fails if
  either name changes.

- **One multi-asset for the three layers.** `transform_month` writes and
  publishes Bronze, Quarantine and Silver in one call. Splitting it into three
  assets would mean changing tested code, so the layers are three outputs of one
  step. Silver's manifest is published last, so a published Silver manifest
  means the whole month is done ([`medallion.md`](medallion.md)).
- **Storage is a Dagster resource.** The `S3StorageAdapter` is built once from
  the `S3_*` variables, the same way the CLIs do it. Nothing else creates a
  boto3 client, and tests replace it with `moto`.
- **Assets call the library functions, not the CLIs.** Calling `ingest_month`
  directly gives typed exceptions (`DownloadError`, `ValidationError`,
  `PublicationError`, `StorageError`) instead of exit codes, which section 8
  needs to name the failed stage.


## 3. Monthly partitions

- The partition set is a Dagster `MonthlyPartitionsDefinition`, one partition per
  calendar month. Dagster's partition key is `YYYY-MM-01`; the month passed to
  the pipeline is its first seven characters, `YYYY-MM`.
- The conversion happens in **one function**, which calls
  `cityflow.ingestion.download.parse_month`, the single source of truth for the
  month format. A month that does not parse stops the run before any stage
  starts.
- The first partition is `2025-01`, the first month in the project baseline. The
  end is open, so a new month appears as soon as it starts. A month whose TLC
  file is not published yet fails at `download` with a 4xx and changes nothing
  ([`ingestion.md`](ingestion.md), section 5).
- Every monthly asset receives the same partition key in the same run, so
  `raw_trips`, `medallion_layers` and the object keys under
  `year=<YYYY>/month=<MM>/` cannot disagree about the month.

**Partition boundaries.** January's data is the `year=2025/month=01` folder and
nothing else. The reject rule `pickup_outside_month` already keeps trips from
other months out of Silver, so the partitions do not overlap. Tests check the
boundaries with trips on the last second of one month and the first second of
the next (section 9).


## 4. Gold and the months it reads

Gold is **not** partitioned, and this is the one place the design differs from
"everything is per month". `gold.md` (section 6) defines a build as a full
rebuild: every mart is a `table` replaced on each build from all months in the
dbt var `source_months`, and nothing is appended. A build that listed only
`2025-02` would drop January from the marts.

So the Gold step works like this:

1. List the months whose **Silver manifest is `published`**.
2. Pass them as `source_months`, sorted, to `dbt build`.
3. Rebuild the three marts from those months.

| Consequence | Why it is good |
|---|---|
| Rerunning Gold, or running it after any month, gives the same marts for the same set of published months | Deterministic; no duplicates (the existing `gold.md` rebuild test covers this) |
| A month that failed before Silver was published is left out, not read half-done | `stg_silver_trips` would otherwise fail on a missing file |
| A backfill of two months changes only those months' Raw/Bronze/Silver objects; the other months' objects are never written | "Other months unchanged" holds for stored objects. The marts are rebuilt as a whole, with identical values for unchanged months |
| Build time grows with the number of months | Accepted: about 3.25 million Silver rows per month, so a handful of months rebuilds quickly in DuckDB. Incremental marts were rejected in `gold.md` for the same reason |

Alternatives considered and not chosen: incremental marts that replace one
`source_month` (changes Epic 5's tested design and adds a way to leave a month
half-replaced) and one table per month (the dashboard would have to union them).

**One month and Gold in one run (checked on 2026-12-01).** Selecting every
asset in the UI and materializing partition `2025-01` started **one** run with
the steps `raw_trips`, `medallion_layers`, `gold_marts`, in that order: Gold
started only after the month's layers were published. No separate Gold job is
needed for a single month.

**Open question (to verify in the backfill issue):** the same selection with
*several* partitions (a backfill). Dagster may then run Gold once per month or
once after all months; either is correct, because each build reads every
published month, but it changes the run time.


## 5. Reruns: what each stage does when the month is repeated

The stages are already safe to repeat. The orchestration relies on that and
adds no second layer of state.

| Stage | Month already done | Result |
|---|---|---|
| `raw_trips` | Raw manifest `published`, same SHA-256 | Nothing is written, outcome `skipped`. The file is still downloaded and validated first, then compared ([`ingestion.md`](ingestion.md), section 7). |
| `raw_trips` | Raw manifest `published`, different SHA-256 | `PublicationError`; existing data untouched. Manual review. |
| `raw_trips` | Interrupted earlier run (`pending`) | Verified and completed (`recovered`) or published again, per `ingestion.md` section 8. |
| `medallion_layers` | Layers published | The month is transformed again from the published Raw file; layers are overwritten at the same keys and stale objects are removed. Same Raw bytes give the same row counts. |
| `gold_marts` | Marts exist | Tables are replaced from all published months (section 4). |

"Reuse valid published Raw inputs" is the `skipped` row: a rerun never replaces a
valid Raw file, and a different file for a published month is an error, not an
overwrite.

The claim "same month twice gives the same row counts, unique keys and business
aggregates" is checked by a test (section 9), not assumed.


## 6. Failed runs and retries

A failed run is retried by running the same month again. Nothing needs to be
cleaned up first, because of how the stages publish:

| Failed at | State left behind | Retrying the month |
|---|---|---|
| `download` or `validate` | Nothing uploaded | Runs from the start |
| `publish` (Raw) | Raw manifest `pending`, or none | `recovered` or `published` ([`ingestion.md`](ingestion.md), section 8) |
| `medallion_layers`, before any upload | Raw published; no new layer objects | Runs from the start |
| `medallion_layers`, between uploads | Some layers replaced, Silver manifest not yet new | Runs from the start; all layers are written again, Silver last |
| `gold_marts` | Silver published; marts old or partly rebuilt | Rebuild replaces the tables from all published months |

- Use **Retry from failure** (UI) or rerun the failed partition: both reach the
  same state, because each stage is a complete, repeatable step.
- A month is complete only when its Silver manifest is `published` **and** Gold
  was built after it. Dagster's materialization state shows the first; the
  marts' `source_month` column shows the second.
- A failed run must never leave a mart with a month's rows only half-loaded.
  dbt builds each table in one statement and the DuckDB file takes one writer
  at a time (section 7), so a failed build leaves the previous table, not a
  partial one **(to verify with the failure-injection test in section 9)**.


## 7. Concurrency

The shared VM has 8 GB of memory and one DuckDB file, so only **one pipeline run
is active at a time**.

- `dagster.yaml` configures the `QueuedRunCoordinator` with
  `max_concurrent_runs: 1`. A second run waits in the queue instead of starting.
  Ordinary Dagster concurrency settings are used first, with no extra service
  and no lock server.
- Two monthly runs in a backfill therefore run one after the other. Order does
  not matter: the months write to separate folders.
- The limit protects correctness as well as memory: DuckDB allows one writer per
  database file, so two Gold builds at once would fail on the file lock.
- Raw already has its own guard: a second run publishing the same month loses
  the conditional manifest write and fails with `PublicationError`
  ([`ingestion.md`](ingestion.md), section 7).

**Limit of the queue (to verify):** the queue is applied by the Dagster daemon.
A command that runs a job in the current process, such as
`dagster asset materialize`, may bypass it. The runbook (section 10) therefore
tells the operator to launch runs through the UI, or through a CLI path that
goes through the daemon, and not to start a second run by hand while one is
active. Test coverage for the limit is described in section 9.


## 8. Run metadata

Every run answers three questions without reading logs.

| Question | Where it is recorded |
|---|---|
| Which month was requested? | The Dagster partition key, plus a run tag `cityflow/month` = `YYYY-MM` added by `raw_trips` and `medallion_layers`, so runs can be filtered by month in the run list |
| What happened? | Asset metadata: `month` and `outcome` (`published`, `skipped`, `recovered`) on `raw_trips`; `month` and `row_count` on each layer; `source_months` and `dagster/row_count` on the Gold models (row counts on the three marts); the result of each dbt test as an asset check |
| Which stage failed? | The step fails with a Dagster `Failure` whose metadata has `stage`, `reason` and, for a monthly asset, `month`. The original exception and traceback stay attached as its cause |

The helpers are in `orchestration/run_metadata.py`. Each asset wraps its call in
`failed_stage(<table>, month)`, which maps the exception type to a stage:

| Asset | Exception | `stage` |
|---|---|---|
| all | `KeyError` while building the storage adapter (an `S3_*` variable is missing) | `config` |
| `raw_trips` | `DownloadError`, `httpx.HTTPError` | `download` |
| `raw_trips` | `ValidationError` | `validate` |
| `raw_trips` | `PublicationError`, `StorageError` | `publish` |
| `medallion_layers` | `TransformInputError`, `ValidationError` | `input` |
| `medallion_layers` | `polars` errors, `CountMismatchError` | `transform` |
| `medallion_layers` | `PublicationError` | `publish` |
| `medallion_layers` | `StorageError` | `storage` |
| `gold_marts` | `StorageError` while listing the Silver manifests | `storage` |
| `gold_marts` | no month has published Silver | `input` |
| `gold_marts` | the dbt build failed (a model or a test) | `dbt` |

The Raw and layer stages are exactly the ones the two CLIs log
([`ingestion.md`](ingestion.md), section 5; `cityflow.transform.__main__`), so a
failure reads the same in Dagster and in a terminal. Credentials are never put
in metadata, tags or logs: the S3 keys are read only by `create_s3_client` and
appear in no error message.

**Mart row counts.** `dagster-dbt` can fetch row counts itself
(`fetch_row_counts()`), but it queries through a dbt adapter inside the Dagster
process, which did not see the tables the dbt process had just built (every
query failed with `Catalog Error ... does not exist`, and the counts were
silently left out). So `gold_marts` holds back the three marts' outputs until
`dbt build` has exited, then counts their rows with a read-only DuckDB
connection (`orchestration.gold.count_rows`) and reports them as
`dagster/row_count`. If the build fails, the marts that were built are still
reported, without a count. Only the marts built in the run are counted: a run
of part of Gold may build none (below).

**Gold in parts.** In a backfill, Dagster runs Gold in two parts: first the
models that need no Silver (`taxi_zone_lookup`, `dim_zone`), at once, and after
every month of the backfill the rest, once, from all published months (checked
on 2026-12-07). On a new DuckDB file the first part must not touch
`stg_silver_trips`, which does not exist yet. dbt's default test selection would
add the `relationships` test between `stg_silver_trips` and `dim_zone` to it, so
`gold_marts` sets `DBT_INDIRECT_SELECTION=buildable`: a test runs only when every
model it reads is built in the run or upstream of one that is. A full build
still runs every test. `test_a_run_that_builds_no_mart_works_on_an_empty_database`
covers this case.

**dbt tests that read two nodes.** `int_trips_with_pickup_zone_keeps_trip_count`
and the three `*_reconciles_with_silver` tests each read two nodes (two models,
or the Silver source and a mart), so `dagster-dbt` cannot infer which asset they
check. Each one names its model in its config,
`{{ config(meta={'dagster': {'ref': {'name': '<model>'}}}) }}`, which makes it an
asset check on that model instead of an observation with a `WARNING`.
`tests/unit/test_orchestration_dbt.py` checks all four.


## 9. Tests

Tests follow the existing approach: no real network and no RustFS. They use
`moto` for S3 and small synthetic Parquet files, and run assets in-process with
Dagster's `materialize(...)` and an explicit partition key.

| What is checked | How |
|---|---|
| The month reaches every stage | Run `2025-02`; assert the Raw, Bronze, Silver and Quarantine keys all contain `year=2025/month=02` and the manifests name `2025-02` |
| Partition boundaries | A synthetic file with trips at the last second of the month and the first second of the next: the next month's trip is rejected as `pickup_outside_month`, not counted twice |
| Same month twice | Run, snapshot row counts, unique keys and mart aggregates, run again, compare; `raw_trips` reports `skipped` the second time |
| Failed run, then retry | Make `gold_marts` fail once, assert the marts hold the previous values, retry, assert the complete result with no duplicate keys |
| Two-month backfill | Run `2025-01` and `2025-02`; both outputs exist and are separate, and a third published month's objects are byte-identical before and after |
| Concurrency limit | The configured value is 1 (read from `dagster.yaml`); a queued-coordinator test, if Dagster's test utilities allow it (to verify) |
| Metadata (done) | A run has the `cityflow/month` tag; a failed run's `Failure` carries `stage` for every stage of every asset; each mart has `dagster/row_count` and `source_months` (`tests/unit/test_orchestration_assets.py`, `tests/integration/test_gold_marts_asset.py`) |

The synthetic datasets are kept small (tens of rows, see
`cityflow.gold.fixture` for the existing pattern), so the whole set runs in the
normal `pytest` job.


## 10. Operator runbook

### 10.1 Start Dagster

1. Open the SSH tunnel to RustFS and keep it open (README, "Object storage
   (RustFS)"). Every asset reads or writes the bucket.
2. Check `.env`: `S3_BUCKET`, `S3_ENDPOINT_URL`, `S3_ACCESS_KEY` and
   `S3_SECRET_KEY`. `dagster dev` loads `.env` from the repository root by itself.
3. From the repository root, set `DAGSTER_HOME` to the **absolute** path of
   `orchestration/` and start Dagster:

   ```powershell
   $env:DAGSTER_HOME = "$PWD\orchestration"
   uv run dagster dev
   ```

   In Bash: `DAGSTER_HOME="$PWD/orchestration" uv run dagster dev`.
4. Open `http://127.0.0.1:3000`.

If port 3000 is already used by another program, Dagster stops with
`error while attempting to bind on address ('127.0.0.1', 3000)`. Start it on
another free port instead, for example `uv run dagster dev --port 3001`, and
open that port.

If the startup log says `Using temporary directory ... for storage`,
`DAGSTER_HOME` is not set in this terminal: Dagster then ignores `dagster.yaml`,
so the one-run limit is off and the run history is lost on exit. Stop it and set
the variable first. `dagster dev` also prints a `SupersessionWarning` suggesting
`dg dev`; it is only a warning.

### 10.2 Run one month, Raw to Gold

1. **Assets → Global asset lineage.** Select every asset, or the whole graph.
2. **Materialize**, choose the month's partition (for January 2025:
   `2025-01-01`), and launch.
3. One run executes `raw_trips`, `medallion_layers` and `gold_marts` in order.
   Gold reads every month with published Silver, not only the selected one
   (section 4).

The run of January 2025 on 2026-12-01, through the SSH tunnel from a
development machine:

| Step | Duration | Result |
|---|---|---|
| `raw_trips` | 17 s | `skipped`: January was already published with the same SHA-256 |
| `medallion_layers` | 2 min 40 s | 3,475,226 input, 3,251,195 Silver, 224,031 Quarantine rows, the same as the AB#4 baseline |
| `gold_marts` | 37 s | all models built, all dbt tests passed |
| whole run | 4 min 51 s | success |

`raw_trips` takes about 17 seconds even when it is `skipped`, because the file
is downloaded and validated before the checksum comparison
([`ingestion.md`](ingestion.md), section 7).

Gold alone (only the dbt assets selected) runs the same `dbt build` and needs no
partition. It fails with `No month has published Silver yet` if no month has
been transformed.

### 10.3 Still to write

These parts are written with the issues that implement them:

1. **Backfill selected months:** UI steps and the CLI form.
2. **Diagnose a failed run:** open the run, read the failed asset's `stage`
   and reason, and match it to the failure tables in
   [`ingestion.md`](ingestion.md) section 5. Typical causes: SSH tunnel closed,
   TLC file not published yet, checksum conflict.
3. **Retry safely:** what to fix first, then **Retry from failure** or rerun the
   same partition. When *not* to retry: a `published` checksum conflict means
   the stored month and the new file differ and needs a manual decision
   ([`ingestion.md`](ingestion.md), section 7).
4. **Check the result:** row counts in the run metadata, and the marts'
   `source_month` list.
5. **Never:** start a second run while one is active; delete objects by hand to
   "reset" a month.


## 11. Configuration

| Setting | Where | Meaning |
|---|---|---|
| `S3_BUCKET`, `S3_ENDPOINT_URL`, `S3_ACCESS_KEY`, `S3_SECRET_KEY` | environment (`.env`) | Same variables as ingestion. `S3_BUCKET` is read when a run starts (`EnvVar`), the keys by `create_s3_client` |
| `CITYFLOW_SILVER_ROOT` | set by `gold_marts` | Not set by the operator: the asset sets it to `s3://<S3_BUCKET>/silver/nyc_tlc/yellow_taxi` for each run, so Gold reads the bucket the pipeline wrote to |
| `CITYFLOW_DUCKDB_PATH` | environment, optional | DuckDB file for the marts. Default: the absolute path of `dbt/cityflow.duckdb`, the same file a manual `dbt build` writes. (dbt runs from inside `dbt/`, so the relative default in `profiles.yml` cannot be used.) |
| `DBT_INDIRECT_SELECTION` | set by `gold_marts` | Not set by the operator: `buildable`, so a run of part of Gold runs only the dbt tests it can (section 8, "Gold in parts") |
| `DAGSTER_HOME` | environment | **Absolute** path of `orchestration/`, which holds `dagster.yaml`; the run history (`history/`, `logs/`, `schedules/`) is written next to it and ignored by Git |
| `max_concurrent_runs` | `dagster.yaml` | 1 |

The dbt target is `rustfs` for real runs (set on the `dbt` resource in
`orchestration/definitions.py`) and `dev` (local Silver fixture) in tests.
`dagster dev` re-parses the dbt project at startup; the tests parse it once per
session (`tests/conftest.py`). Parsing needs no credentials: `_sources.yml` has a
placeholder default for `CITYFLOW_SILVER_ROOT` ([`gold.md`](gold.md), section 2).


## 12. Implementation order

| Step | Issue | What | Status |
|---|---|---|---|
| 1 | Dagster project setup | dependencies, `orchestration/` package, `dagster.yaml` with SQLite storage and the run limit, `dagster dev` starts | done |
| 2 | Asset definitions | `raw_trips`, `medallion_layers`, storage resource, tests with `moto` | done |
| 3 | dbt integration | `gold_marts` through `dagster-dbt`, months from published Silver manifests | done |
| 4 | Run metadata | stage on failure, `cityflow/month` tag, mart row counts, dbt tests as checks | done |
| 5 | Reruns and backfills | the tests in section 9, the rest of the runbook (section 10) | to do |
| 6 | Schedule, alerts, Compose | later; only after reruns are proven safe | to do |

The partition definition is needed from step 2 in practice (assets are written
per month from the start), but step 5 is where the rerun guarantees are proven
and documented.

# Orchestration: Dagster pipeline, monthly partitions, reruns and backfills

**Status:** implemented for EPIC-06. The asset graph from Raw to the Gold marts
(sections 2 to 4), the monthly partitions, the one-run limit, the run metadata
(section 8) and the weekly schedule (section 10.4) are in `orchestration/`; the
Dagster UI and daemon run in Compose (section 10.1). One month was run end to
end against RustFS on 2026-12-01, and a two-month backfill on 2026-12-07
(section 10). The rerun, retry and backfill guarantees are checked by tests
(section 9). Failure alerts are not part of EPIC-06: a failed run shows its
stage in the UI (section 10.5).

Dagster runs the existing stages for one month, or for several selected months,
and records what happened. It adds no business logic: every asset is a thin
wrapper around code that already exists and is already tested
([`ingestion.md`](ingestion.md), [`medallion.md`](medallion.md),
[`gold.md`](gold.md)). This document is the design and the runbook: how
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

Not in scope: failure alerts (notifications outside the Dagster UI), and any
change to the ingestion, transform or dbt logic.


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
| `gold_marts` | one per dbt model and seed | no | `dbt build` through `dagster-dbt` | the three marts, the trip fact table `fct_trips` and the pipeline status tables in the DuckDB file; dbt tests appear as asset checks |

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
3. Rebuild the Gold tables (the three marts, `fct_trips` and the pipeline status tables) from those months.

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

**Several months and Gold in one backfill (checked on 2026-12-07).** The same
selection with the partitions `2025-01` and `2025-02` started a backfill of
four runs, one at a time:

| Order | Run | Duration |
|---|---|---|
| 1 | Gold models that need no Silver: `taxi_zone_lookup`, `dim_zone` | 31 s |
| 2 | `2025-01`: `raw_trips` (`skipped`), `medallion_layers` | 4 min 36 s |
| 3 | `2025-02`: `raw_trips` (`published`), `medallion_layers` | 5 min 46 s |
| 4 | the rest of Gold, once, with `source_months` `["2025-01", "2025-02"]` | 1 min 11 s |

Dagster waits for every month in the backfill before the Gold models that read
Silver, so Gold is built **once**, from all months. The marts then had 59 days
(31 + 28) and 1,416 day-and-hour rows (59 × 24). The whole backfill took
14 min 13 s.

So no separate Gold job and no named monthly job are needed: selecting every
asset and choosing the months gives the right runs, for one month and for a
backfill. Running Gold in two parts needs care on a new DuckDB file
(section 8, "Gold in parts").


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

- Use **Re-execute → From failure** (UI) or rerun the failed partition: both
  reach the same state, because each stage is a complete, repeatable step.
- A month is complete only when its Silver manifest is `published` **and** Gold
  was built after it. Dagster's materialization state shows the first; the
  marts' `source_month` column shows the second.
- A failed run never leaves a mart half-loaded. dbt replaces each table in one
  step and the DuckDB file takes one writer at a time (section 7), so every
  mart is either the previous table or the new one, never part of each. If dbt
  fails between two marts, one mart can be new and another still old until the
  retry rebuilds them all; until then Gold is not complete (see the previous
  point). `test_a_failed_gold_build_keeps_the_marts_and_a_retry_completes_them`
  checks a failure before the marts: they stay exactly the last good build, and
  the retry completes them.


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

**Limit of the queue (checked on 2026-12-05 and 2026-12-07).** The queue is
applied by the Dagster daemon, which `dagster dev` starts:

- Runs launched from the UI, one month or a backfill, wait in the queue. The
  daemon logs `1 runs are currently in progress. Maximum is 1, won't launch more.`
  and the waiting run shows as *Queued*.
- `dagster asset materialize` runs in the terminal's own process and **skips the
  queue**: its log goes straight to `RUN_START`, with no queue step. It can
  start while another run is active.

So the runbook (section 10) launches runs from the UI, and uses the CLI only
for one month when nothing else is running. The configured limit is checked by
`tests/unit/test_orchestration_config.py`; the queue itself needs the daemon,
so it is checked by hand, not by a test.


## 8. Run metadata

Every run answers three questions without reading logs.

| Question | Where it is recorded |
|---|---|
| Which month was requested? | The Dagster partition key, plus a run tag `cityflow/month` = `YYYY-MM` added by `raw_trips` and `medallion_layers`, so runs can be filtered by month in the run list |
| What happened? | Asset metadata: `month` and `outcome` (`published`, `skipped`, `recovered`) on `raw_trips`; `month` and `row_count` on each layer; `source_months` and `dagster/row_count` on the Gold models (row counts on the tables in `MARTS`); the result of each dbt test as an asset check |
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
silently left out). So `gold_marts` holds back the outputs of the tables in
`MARTS` (the three marts, `fct_trips` and the three pipeline status tables;
`gold_build` depends on all the others, so they must be held back in build
order) until
`dbt build` has exited, then counts their rows with a read-only DuckDB
connection (`orchestration.gold.count_rows`) and reports them as
`dagster/row_count`. If the build fails, the marts that were built are still
reported, without a count. Only the marts built in the run are counted: a run
of part of Gold may build none (below).

**Gold in parts.** In a backfill, Dagster runs Gold in two parts: first,
straight away, the models that need no Silver (`taxi_zone_lookup`, `dim_zone`);
then, after every month of the backfill, the rest, once, from all published
months (checked on 2026-12-07). On a new DuckDB file the first part must not touch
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

Tests follow the existing approach: no real network and no RustFS. The rerun
and backfill tests run the real assets with Dagster's `materialize(...)` through
the `pipeline` fixture (`tests/integration/conftest.py`):

- a fake TLC server serves small made-up Parquet files (`tests/taxi_data.py`:
  2025-01 with 5 trips, 2025-02 with 4, including the month boundary and rows
  the quality rules reject);
- `moto`'s in-memory S3 replaces RustFS;
- dbt builds Gold with the `dev` target into a temporary DuckDB file. DuckDB
  cannot see moto's in-memory S3, so the test storage resource copies Silver
  to a local folder, with the bucket's layout, when Gold asks for it.

| What is checked | Test (`tests/integration/test_pipeline_reruns.py` unless noted) |
|---|---|
| The month reaches every stage | `test_the_month_reaches_every_stage`: every object of `2025-02` is under `year=2025/month=02/`, every manifest names `2025-02`, and Gold has only February |
| Partition boundaries | `test_a_trip_belongs_to_the_month_of_its_pickup`: the last second of January stays in January; a February pickup in the January file is rejected as `pickup_outside_month`, so 1 February is counted once |
| Same month twice | `test_running_a_month_again_changes_nothing`: `raw_trips` reports `skipped`; every layer and every mart is identical, with no duplicate keys |
| Failed run, then retry | `test_a_failed_gold_build_keeps_the_marts_and_a_retry_completes_them`: the failure has `stage` `dbt`, the marts keep the last good build, and the retry completes both months |
| Two-month backfill | `test_a_two_month_backfill_leaves_other_months_unchanged`: the runs in the order of the 2026-12-07 backfill (section 4); a month published before is byte for byte unchanged, and Gold has all three months |
| Gold in parts on a new database | `test_a_run_that_builds_no_mart_works_on_an_empty_database` (`tests/integration/test_gold_marts_asset.py`) |
| Concurrency limit | The configured value is 1 (`tests/unit/test_orchestration_config.py`). The queue needs the Dagster daemon, so it was checked by hand (section 7) |
| Metadata | A run has the `cityflow/month` tag; a failed run's `Failure` carries `stage` for every stage of every asset; each mart has `dagster/row_count` and `source_months` (`tests/unit/test_orchestration_assets.py`, `tests/integration/test_gold_marts_asset.py`) |

A test cannot start a real Dagster backfill, which needs the daemon. The
backfill test repeats the runs of the real backfill in the same order; the
2026-12-07 backfill is the evidence that Dagster runs them that way. Each test
with Gold runs a real `dbt build`, so these tests add about three minutes to
the `pytest` job.


## 10. Operator runbook

### 10.1 Start Dagster

Dagster runs in one of two places:

| Where | How | RustFS reached through |
|---|---|---|
| A development machine | `dagster dev` (below) | the SSH tunnel |
| VM 110 | the Compose services `dagster-webserver` and `dagster-daemon` ("On the VM" below) | the Compose network, `http://rustfs:9000` |

Both use the same code and the same `dagster.yaml` (one run at a time).

**On a development machine**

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

**On the VM (Compose)**

The services are in the Compose profile `orchestration`, so
`docker compose up` without it still starts only RustFS. The image is built
from the checked-out code (`Dockerfile`). Run the commands in the repository
folder on VM 110.

1. **Once:** in `.env`, set `S3_ACCESS_KEY`, `S3_SECRET_KEY` and `S3_BUCKET`
   (the same keys and bucket as ingestion), and create the two data folders,
   owned by the image's user (UID 10002):

   ```bash
   sudo mkdir -p /srv/cityflow/dagster /srv/cityflow/gold
   sudo chown 10002:10002 /srv/cityflow/dagster /srv/cityflow/gold
   ```

   `S3_ENDPOINT_URL` in `.env` is not used here: inside Compose, Dagster reaches
   RustFS at `http://rustfs:9000`, so no SSH tunnel is needed. Without the S3
   keys Dagster still starts, but every run fails at stage `publish` or
   `storage` with an access error.
2. **Start** (or, after a code change, rebuild and restart) both services:

   ```bash
   docker compose --profile orchestration up -d --build dagster-webserver dagster-daemon
   docker compose --profile orchestration ps
   ```

   Both should become `healthy` within about two minutes. The first build
   takes several minutes; later builds reuse the installed dependencies unless
   `pyproject.toml` or `uv.lock` changed.
3. **Open the UI.** It listens on `127.0.0.1:3000` on the VM only. From a
   development machine, forward it through SSH and open
   `http://127.0.0.1:3000` there:

   ```bash
   ssh -L 3000:127.0.0.1:3000 <user>@cityflow-dev
   ```

   If port 3000 is busy on the development machine, forward another local port
   (`-L <port>:127.0.0.1:3000`) and open that one. For access over Tailscale,
   set `DAGSTER_BIND_IP` in `.env` to the VM's Tailscale IP, never `0.0.0.0`.
4. **Logs:** `docker compose logs -f dagster-daemon`. Runs execute in the
   daemon container, so their output is there and in the UI.
5. **Stop** Dagster, keeping RustFS running:

   ```bash
   docker compose --profile orchestration stop dagster-webserver dagster-daemon
   ```

Before a restart or rebuild, check under **Runs** that no run is in progress: a
restart of `dagster-daemon` stops the run, and it must be retried
(section 10.6). Run history stays in `/srv/cityflow/dagster` and the Gold
marts in `/srv/cityflow/gold/cityflow.duckdb`, so both survive restarts and
rebuilds.

To check a new image on a development machine without RustFS, build it and let
Dagster load the code (no `.env` needed):

```bash
docker build -t cityflow-dagster:local .
docker run --rm cityflow-dagster:local dagster definitions validate -m orchestration.definitions
```

The last line should be `All code locations passed validation.`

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

### 10.3 Backfill selected months

1. **Assets → Global asset lineage.** Select every asset.
2. **Materialize**, choose the months' partitions (for example `2025-01-01` and
   `2025-02-01`), and launch. With more than one partition Dagster starts a
   **backfill**; follow it under **Overview → Backfills**.
3. The backfill runs one run per month and Gold once at the end, one run at a
   time (section 4). Expect about 5 minutes per month through the SSH tunnel,
   plus about a minute for Gold.
4. Months outside the selection are not touched. Gold is rebuilt from every
   month with published Silver, not only the selected ones.

From the command line there is no range: `--partition-range` needs assets that
process several months in one run, and these assets process one month per run.
Run one month at a time, and only when no other run is active, because the CLI
skips the queue (section 7). The selection is a comma-separated list of asset
keys; the three layers are one step, so all three are selected:

```powershell
uv run dagster asset materialize -m orchestration.definitions --select "raw_trips,bronze/yellow_trips,silver/yellow_trips,quarantine/yellow_trips" --partition 2025-02-01
```

This builds the month up to Silver, without Gold. After the last month, build
Gold once from the UI: select only the dbt assets and materialize (section 10.2,
"Gold alone").

If you select only part of Gold by hand, a dbt test that also checks a model
outside your selection may still run and be logged as a `WARNING`, "Logging an
`AssetObservation` instead of an `AssetCheckResult`". The test ran and its
result is in the log; it is not a failure.

### 10.4 The weekly schedule

`orchestration/automation.py` defines the job `monthly_pipeline` (every asset,
one month per run, Gold in the same run) and the schedule `weekly_new_month`,
which runs it every Monday at 06:00 UTC. TLC publishes a month about two months
late, on no fixed date, so each week the schedule:

1. takes the month after the newest month with published Silver (`2025-01` if
   there is none). A month that failed half-way has no published Silver, so it
   is tried again the next week;
2. **skips** if that month has not ended, if a run for it is already queued or
   running, or if TLC has not published its file yet (a `HEAD` request, nothing
   is downloaded) or cannot be reached;
3. otherwise starts **one** run for that month, tagged `cityflow/month`.

A skip is not a failure: the reason is shown under **Automation →
`weekly_new_month`**, for example `TLC has not published 2026-11 yet`. The run
goes through the queue like any other (section 7), so the schedule never starts
a second run next to an active one. It processes at most one month a week; to
catch up several months at once, use a backfill (section 10.3).

The schedule is **off** until an operator turns it on: **Automation →
`weekly_new_month` → Start schedule**, and off again with **Stop schedule**.
It needs the Dagster daemon, which `dagster dev` and the Compose service
`dagster-daemon` run. Turn it on in one place only, normally the VM: the
schedule's state is kept in each place's run history, and two places with it on
would both start the month.

### 10.5 Diagnose a failed run

Open the failed run and click the failed step. The first line says what failed,
for example `2025-01 failed at stage publish: ...`. The metadata has `stage`,
`reason` and, for a monthly asset, `month`; the original error is below it.

| `stage` | Typical `reason` | Cause | What to do |
|---|---|---|---|
| `config` | the variable's name, for example `'S3_ENDPOINT_URL'` | `.env` lacks an `S3_*` variable | Fix `.env`, restart Dagster, retry |
| `download` | `403 Forbidden` | TLC has not published the month yet (TLC publishes about two months late) | Wait; retry when the file exists |
| `download` | `Failed to download ... after 3 attempts` | Network or TLC server problem | Retry later |
| `validate` | schema or unreadable data | The TLC file breaks the [raw data contract](raw_data_contract.md) | Do not retry; check the file against the contract |
| `publish` | `Failed to read ... from bucket` | The SSH tunnel to RustFS is closed (the cause below says `connection refused`) | Open the tunnel, retry |
| `publish` | `already published with SHA-256 ... but the new file has SHA-256 ...` | TLC changed a published month | **Do not retry.** Decide by hand which file is right ([`ingestion.md`](ingestion.md), section 7) |
| `publish` | `unfinished (pending) publication` | Another run is publishing the month, or one was interrupted with other bytes | Wait for the other run; if none is active, see [`ingestion.md`](ingestion.md), section 8 |
| `input` | `No Raw manifest` or `not published yet` | Raw for the month is missing or unfinished | Run `raw_trips` for the month first |
| `input` | `does not match its manifest` | The stored Raw object was changed | **Do not retry.** Investigate the bucket |
| `transform` | row count mismatch or a `polars` error | A bug or unexpected data | Do not retry blindly; read the error |
| `storage` | `Failed to ...` | Usually the tunnel, as for `publish` | Open the tunnel, retry |
| `input` (Gold) | none; the first line says `No month has published Silver yet` | No month was transformed | Run the monthly assets first |
| `dbt` | dbt failed | A model failed or a dbt test found bad data | Open the step's log; a failed check is on the model's **Checks** tab |

The stage names are the same as in the ingestion and transform CLIs, so
[`ingestion.md`](ingestion.md), section 5, describes the same Raw failures.

### 10.6 Retry safely

1. Fix the cause first (table above). A retry with the same cause fails the
   same way.
2. In the failed run, **Re-execute → From failure**, or materialize the same
   partition again. Both are safe: every stage can be repeated (sections 5
   and 6), and nothing needs to be cleaned up first.
3. **Do not retry** a checksum conflict (`publish`) or a changed Raw object
   (`input`): the stored data and the new data differ, and a person decides.

### 10.7 Check the result

- `raw_trips`: `outcome` is `published`, `skipped` or `recovered`.
- Each layer: `row_count`; Bronze equals Silver plus Quarantine.
- Each mart: `dagster/row_count` and `source_months`; every month you expect is
  in `source_months`.
- The checks of the marts on their **Checks** tab all passed.

### 10.8 Never

- Start a run from the CLI while another run is active: the CLI skips the
  queue (section 7).
- Delete objects by hand to "reset" a month: a rerun replaces what it must.
- Retry a checksum conflict without deciding which file is right.


## 11. Configuration

| Setting | Where | Meaning |
|---|---|---|
| `S3_BUCKET`, `S3_ENDPOINT_URL`, `S3_ACCESS_KEY`, `S3_SECRET_KEY` | environment (`.env`) | Same variables as ingestion. `S3_BUCKET` is read when a run starts (`EnvVar`), the keys by `create_s3_client` |
| `CITYFLOW_SILVER_ROOT` | set by `gold_marts` | Not set by the operator: the asset sets it to `s3://<S3_BUCKET>/silver/nyc_tlc/yellow_taxi` for each run, so Gold reads the bucket the pipeline wrote to |
| `CITYFLOW_DUCKDB_PATH` | environment, optional | DuckDB file for the marts. Default: the absolute path of `dbt/cityflow.duckdb`, the same file a manual `dbt build` writes. (dbt runs from inside `dbt/`, so the relative default in `profiles.yml` cannot be used.) |
| `DBT_INDIRECT_SELECTION` | set by `gold_marts` | Not set by the operator: `buildable`, so a run of part of Gold runs only the dbt tests it can (section 8, "Gold in parts") |
| `DAGSTER_HOME` | environment | With `dagster dev`: the **absolute** path of `orchestration/`, which holds `dagster.yaml`; the run history (`history/`, `logs/`, `schedules/`) is written next to it and ignored by Git. In Compose it is set to `/dagster_home`, a volume, with `dagster.yaml` mounted into it |
| `max_concurrent_runs` | `dagster.yaml` | 1 |
| `DAGSTER_BIND_IP`, `DAGSTER_PORT` | environment (`.env`), Compose only | Where the UI of the Compose service listens on the VM. Default `127.0.0.1` and `3000` |
| `CITYFLOW_DATA_DIR` | environment (`.env`), Compose only | On the VM `/srv/cityflow`: run history in `dagster/`, the Gold DuckDB file in `gold/` |

The dbt target is `rustfs` for real runs (set on the `dbt` resource in
`orchestration/definitions.py`) and `dev` (local Silver files) in tests.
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
| 5 | Reruns and backfills | the tests in section 9, the rest of the runbook (section 10) | done |
| 6 | Schedule, Compose, runbook | the weekly schedule (section 10.4), the Dagster UI and daemon in Compose and their runbook (section 10.1). Failure alerts were left out: they are not an EPIC-06 acceptance criterion | done |

The partition definition is needed from step 2 in practice (assets are written
per month from the start), but step 5 is where the rerun guarantees are proven
and documented.

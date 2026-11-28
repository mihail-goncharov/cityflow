# Orchestration: Dagster pipeline, monthly partitions, reruns and backfills

**Status:** proposed design for EPIC-06. Nothing described here is implemented
yet: `orchestration/` is empty and Dagster is not a dependency. Sections marked
**(to verify)** depend on Dagster behaviour that must be confirmed by a small
spike in the first issue before the code relies on it.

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
raw_trips ──► medallion_layers ──┬─► bronze
 (month)        (month)          ├─► silver ─────┐
                                 └─► quarantine  │
                                                 ▼
                                    gold_marts (dbt, all published months)
```

| Asset | Partitioned | Wraps | Produces |
|---|---|---|---|
| `raw_trips` | monthly | `cityflow.ingestion.pipeline.ingest_month` | Raw object and `manifest.json` (outcome `published`, `skipped` or `recovered`) |
| `medallion_layers` | monthly | `cityflow.transform.pipeline.transform_month` | Bronze, Silver, Quarantine and the quality summary for the month |
| `gold_marts` | no | `dbt build` through `dagster-dbt` | the three marts in the DuckDB file |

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

**Open question (to verify):** how Dagster launches an unpartitioned asset
downstream of a partitioned one in a backfill. If a backfill cannot include
`gold_marts`, the fallback is two jobs: `month_job` (`raw_trips` and
`medallion_layers`, partitioned) and `gold_job` (`gold_marts`), and the
operator runs `gold_job` once after the backfill. The design above holds either
way; only the number of clicks changes.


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
| Which month was requested? | The Dagster partition key, plus a tag `cityflow/month` = `YYYY-MM` on the run, so runs can be searched by month |
| What happened? | `MaterializeResult` metadata on each asset: `outcome` (`published`, `skipped`, `recovered`), `row_count` per layer, `sha256` and `ingested_at` of the Raw file, duration |
| Which stage failed? | Each asset catches its stage exceptions and raises a Dagster `Failure` whose metadata has `stage` (`config`, `download`, `validate`, `publish`, `input`, `transform`, `storage`) and the reason |

The stage names are the ones the two CLIs already log
([`ingestion.md`](ingestion.md), section 5; `cityflow.transform.__main__`), so a
failure reads the same in Dagster and in a terminal. Credentials are never put
in metadata, tags or logs.

The Gold step records the list of months it built (`source_months`) and the row
counts of the three marts.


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
| Metadata | A successful run has `cityflow/month` and `outcome`; a failed run's `Failure` carries `stage` |

The synthetic datasets are kept small (tens of rows, see
`cityflow.gold.fixture` for the existing pattern), so the whole set runs in the
normal `pytest` job.


## 10. Operator runbook (outline, filled in with the implementation)

This section is written once the commands exist. It will contain:

1. **Run one month:** UI steps and the CLI command for `2025-01`.
2. **Backfill selected months:** UI steps and the CLI form, one run per month.
3. **Diagnose a failed run:** open the run, read the failed asset's `stage`
   and reason, and match it to the failure tables in
   [`ingestion.md`](ingestion.md) section 5. Typical causes: SSH tunnel closed,
   TLC file not published yet, checksum conflict.
4. **Retry safely:** what to fix first, then **Retry from failure** or rerun the
   same partition. When *not* to retry: a `published` checksum conflict means
   the stored month and the new file differ and needs a manual decision
   ([`ingestion.md`](ingestion.md), section 7).
5. **Check the result:** row counts in the run metadata, and the marts'
   `source_month` list.
6. **Never:** start a second run while one is active; delete objects by hand to
   "reset" a month.


## 11. Configuration

| Setting | Where | Meaning |
|---|---|---|
| `S3_BUCKET`, `S3_ENDPOINT_URL`, `S3_ACCESS_KEY`, `S3_SECRET_KEY` | environment | Same variables as ingestion; read once by the storage resource |
| `CITYFLOW_SILVER_ROOT`, `CITYFLOW_DUCKDB_PATH` | environment | Same as dbt ([`gold.md`](gold.md), section 2); the Gold asset sets `CITYFLOW_SILVER_ROOT` to the bucket's Silver prefix |
| `DAGSTER_HOME` | environment | Folder with `dagster.yaml` and the SQLite run history. Outside Git |
| `max_concurrent_runs` | `dagster.yaml` | 1 |

The dbt target is `rustfs` for real runs and `dev` (local Silver files) in tests,
as in [`gold.md`](gold.md).


## 12. Implementation order

| Step | Issue | What |
|---|---|---|
| 1 | Dagster project setup | dependencies, `orchestration/` package, `dagster.yaml` with SQLite storage and the run limit, `dagster dev` starts. Includes the three spikes marked (to verify) |
| 2 | Asset definitions | `raw_trips`, `medallion_layers`, storage resource, tests with `moto` |
| 3 | dbt integration | `gold_marts` through `dagster-dbt`, months from published Silver manifests |
| 4 | Run metadata | outcome, counts, stage on failure, `cityflow/month` tag |
| 5 | Reruns and backfills | monthly partitions on the assets, the tests in section 9, runbook (section 10) |
| 6 | Schedule, alerts, Compose | later; only after reruns are proven safe |

The partition definition is needed from step 2 in practice (assets are written
per month from the start), but step 5 is where the rerun guarantees are proven
and documented.

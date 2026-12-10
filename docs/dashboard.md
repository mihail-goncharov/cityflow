# Dashboard: Streamlit on Gold

**Status:** in progress for AB#7. The application frame, the data access
layer, the sidebar filters, the KPIs, the charts and the pipeline status page
are implemented, and it runs locally or as a Docker Compose service
(section 11). Screenshots are in section 12. The check on the development
server is still open (section 13).

The dashboard is a Streamlit application in the `cityflow.dashboard` package
(`src/cityflow/dashboard/`). It reads **only Gold**
([`gold.md`](gold.md)): the DuckDB file that dbt builds. It never reads Raw,
Bronze, Silver or RustFS, so it needs no S3 credentials.


## 1. Running it

```bash
uv run streamlit run src/cityflow/dashboard/app.py
```

In Docker, see section 11.

Open http://localhost:8501. Build Gold first (README, section 7, or a Gold run
in Dagster, [`orchestration.md`](orchestration.md)). `uv sync` installs the
`cityflow` package into `.venv`, so the page imports `cityflow.dashboard` from
any working directory.

| Setting | Where | Default | Meaning |
|---|---|---|---|
| `CITYFLOW_DUCKDB_PATH` | env var | `dbt/cityflow.duckdb` (absolute) | The Gold file. The same variable and default as dbt and Dagster, so all three use one file. An empty value counts as not set. |
| `cache_ttl_seconds` | `src/cityflow/dashboard/config.py` | 600 | How long a cached query result is kept (section 5). |

Settings are read in one place, `src/cityflow/dashboard/config.py`
(`load_settings()`), on each page run, so tests can change them.


## 2. What it reads

| Gold object | Used for |
|---|---|
| `fct_trips` | Every KPI and chart: one row per trip, filtered with `WHERE` and summed with `GROUP BY` ([`gold.md`](gold.md), section 3) |
| `dim_zone` | Zone names for the pickup and drop-off filters and the zone rankings |
| `dim_payment_type` | Payment type names for the payment filter and the payment chart |
| `pipeline_months`, `pipeline_rule_counts`, `gold_build` | The pipeline status page (section 9; [`gold.md`](gold.md), section 3) |

A query sums inside DuckDB and returns only its small result: the dashboard
never loads all trips into Python.


## 3. Modules

| Module | Role |
|---|---|
| `src/cityflow/dashboard/app.py` | The entry point: the title and two pages in the sidebar, **Trips** (opens first: the Gold period, filters, KPIs and charts, or a message, section 6) and **Pipeline status** (section 9). |
| `src/cityflow/dashboard/config.py` | Settings from the environment. |
| `src/cityflow/dashboard/data.py` | `run_query`: one read-only query on the Gold file, and `GoldUnavailable` (section 4). |
| `src/cityflow/dashboard/filters.py` | `Filters` and `where_clause` (section 4). |
| `src/cityflow/dashboard/sidebar.py` | The filter widgets and the reset button; returns a `Filters` (section 4). |
| `src/cityflow/dashboard/queries.py` | Cached Gold queries (section 5): `date_range`, `zones`, `payment_types`, `kpis`, and `cached_query` for any other query. |
| `src/cityflow/dashboard/chart_queries.py` | Queries behind the nine charts, one function each (the daily trips and total charged share one): `daily_trips`, `monthly_trips`, `hourly_trips`, `weekday_trips`, `payment_type_totals`, `top_pickup_zones`, `top_dropoff_zones`, `fare_by_distance` ([`kpi_dictionary.md`](kpi_dictionary.md), section 7). Cached with `queries.cached_query`. |
| `src/cityflow/dashboard/kpi_cards.py` | The row of KPI cards and how values are shown: dollars, minutes, miles (section 7). |
| `src/cityflow/dashboard/charts.py` | The nine Plotly charts and their layout (section 8), and the rules chart of the status page. |
| `src/cityflow/dashboard/status_queries.py` | Queries behind the status page: `last_build`, `months`, `rejection_rules`. Cached with `queries.cached_query`. |
| `src/cityflow/dashboard/status_page.py` | The pipeline status page (section 9). |


## 4. Data access

**Read-only, one connection per query.** `run_query` opens the Gold file
read-only, runs one query and closes the file at once. DuckDB lets a process
write to a file only while no other process holds it open, so a dashboard that
kept a connection open would make the next Gold build in Dagster fail. Opening
the file takes milliseconds, and the cache (section 5) answers repeated
questions without opening it at all.

**Parameterised SQL.** Values are passed as `?` parameters, never pasted into
the SQL text. Results are Polars DataFrames, which Streamlit and Plotly accept
directly.

**Filters.** `Filters` holds the sidebar's choices: a date range and the
chosen pickup zones, drop-off zones and payment types. `where_clause(filters)`
turns them into one `WHERE` clause on `fct_trips` columns plus its parameter
list, so a filter means the same thing on every KPI and chart:

- An empty choice means **all**, and adds no condition.
- Both dates are inclusive, on `pickup_date` (New York local time).
- Filters combine with `AND`.
- A filter that matches nothing gives an empty result, not an error.
- The columns are unqualified. `dim_payment_type` also has `payment_type`, so a
  query joins it with `USING (payment_type)`, which keeps a single
  `payment_type` column; `dim_zone` shares no column name with `fct_trips`.

**The sidebar** (`sidebar.py`) offers what Gold holds: the dates between its
first and last pickup date, every TLC zone for pickup and drop-off, and every
payment type. Zones are labelled "Zone (Borough)"; zone names are not unique,
so a label two zones share gets the ID added ("Corona (Queens) #56"). While a
date range is half picked, the filter is "from the start date on". **Reset
filters** forgets every choice in an `on_click` callback, which runs before the
widgets are drawn again: Streamlit does not allow changing a widget's state
after it is drawn.


## 5. Caching

Streamlit runs the whole script again on every click, so the Gold queries are
cached with `st.cache_data`:

- **A new Gold build is seen at once.** Each cached function takes the Gold
  file's modification time as an extra argument. A build rewrites the file,
  the time changes, and the next query misses the cache.
- **The time limit** (`cache_ttl_seconds`) only keeps old entries from piling
  up in memory; it is not what makes new data appear.
- **Errors are not cached.** If Gold is missing on the first page run, the next
  run tries again, so Gold built in the meantime appears.
- A cached function's arguments must not start with `_`: Streamlit leaves
  those out of the cache key, which would switch off the point above.


## 6. Messages

The page shows a message instead of a traceback when it cannot show data:

| Situation | Cause found by | Message |
|---|---|---|
| The Gold file does not exist | the file check before opening | "No Gold data yet. Build Gold with Dagster first." |
| The file is held by a writer | `duckdb.IOException` on opening | "Gold cannot be opened right now, most likely because Dagster is rebuilding it. Try again in a minute." |
| A table is missing (Gold built before the table existed) | `duckdb.CatalogException` | "Gold is out of date: a table the dashboard needs is missing. Rebuild Gold with Dagster." |
| Gold has no trips | `date_range` returns nothing | "Gold has no trips yet. Build Gold from at least one published Silver month." |
| The filters match no trip | `kpis` returns nothing | "No trips match these filters. Change or reset the filters in the sidebar." |

The first three are `GoldUnavailable` (`src/cityflow/dashboard/data.py`), shown as a warning.
A missing and a locked file both raise `duckdb.IOException`, so `run_query`
checks that the file exists before it opens it.


## 7. KPIs

Six cards in two rows of three (so long dollar amounts have room), over the
trips that match the filters. Their definitions,
including why the page says "Total charged" and averages the tip over card
trips only, are in [`kpi_dictionary.md`](kpi_dictionary.md), section 6.

| Card | Shown as |
|---|---|
| Trips | thousands separators: `6,556,228` |
| Total charged | whole dollars: `$175,102,952`; its help text says it is not revenue |
| Average distance | miles, 2 decimals: `3.15 mi` |
| Average duration | minutes, 1 decimal: `14.9 min` |
| Average fare | dollars and cents: `$17.99` |
| Average card tip | dollars and cents: `$4.08`; `–` when the filters leave no card trip |

- All six come from **one** query (`queries.kpis`): the card tip uses
  `count(*) filter (where payment_type = 1)`, so no second pass is needed.
  Over all 6.5 million trips of January and February 2025 it takes about
  110 ms without the cache.
- Money stays in integer cents until it is shown. Averages of cents are
  rounded with `average_cents`, half away from zero with integers only, the
  rule of `avg_fare_cents` in the marts; whole dollars use the same rule.
- Turning cents into dollars and seconds into minutes happens only in
  `kpi_cards.py`.

The example values are from the January and February 2025 Gold build, with no
filter.


## 8. Charts

Nine charts under the KPI cards, all over the filtered trips. What each one
measures is defined in [`kpi_dictionary.md`](kpi_dictionary.md), section 7.

| Row | Left | Right |
|---|---|---|
| 1 | Daily trips (line, two thirds of the width) | Monthly trips (columns, one third: a few bars only) |
| 2 | Total charged per day (line, full width) | |
| 3 | Trips by hour of day (columns) | Average trips per day by day of week (columns) |
| 4 | Top 10 pickup zones (bars, busiest on top) | Top 10 drop-off zones (bars) |
| 5 | Total charged by payment type (bars, largest on top) | Average fare by trip distance (columns) |

- Each function in `charts.py` takes a table from `chart_queries.py` and
  returns a Plotly figure; `render_charts` queries the data and draws them.
- Every chart shows one measure, so all use one colour (`#257de0`) and no
  legend. The colour passes the contrast check on light and dark surfaces.
  Bars are thin (`bargap=0.4`) with rounded ends; lines are 2 px.
- Money is shown in dollars, and the two "total charged" titles say "not
  revenue" (KPI dictionary, section 2).
- Hovering a point or bar shows its exact value.
- If Gold becomes unavailable between the KPIs and the charts (Dagster starts
  a build), the charts are replaced by the same warning as in section 6.
- On January and February 2025 the first load of the page takes about 5 s;
  a filter change answered from the cache takes about 0.2 s.


## 9. Pipeline status page

The second page in the sidebar shows what the pipeline put into Gold and what
its quality rules rejected. Every value comes from the pipeline status tables,
which dbt copies from the Silver manifests and quality summaries on each build
([`gold.md`](gold.md), section 3); nothing on the page is typed in by hand.
The filters belong to the Trips page and do not apply here.

| Part | Shows | From |
|---|---|---|
| Card "Last successful build" | when the last Gold build whose tests all passed finished, in UTC | `gold_build.built_at` |
| Card "Months in Gold" | how many months Gold holds | `pipeline_months` |
| Card "Trips in Gold" | trips in `fct_trips` | `gold_build.trips` |
| Card "Rows rejected" | rows the quality rules rejected, of all input rows: `30 of 1,500` | `pipeline_months`, summed |
| Caption | the months and the first and last pickup date | `gold_build` |
| Table "Rows per month" | for each month: when Silver was processed (UTC), input, accepted and rejected rows, and the rejected share in % | `pipeline_months` |
| Chart | rows each quality rule rejected over all months, the most on top; rules that rejected nothing are left out | `pipeline_rule_counts`, summed |

- **"Last successful" is meant literally.** When a dbt test fails, dbt skips
  `gold_build` and its row from the previous successful build stays, so the
  page never shows a failed build as the latest.
- **Processed records are the input rows** (Bronze rows read by the transform);
  accepted rows are the trips that reached Silver and Gold. A dbt test checks
  that accepted rows, the Silver manifest and `fct_trips` agree for every month.
- The rejected share is empty for a month with no input rows, instead of a
  division by zero.
- If no rule rejected a row, the chart is replaced by "No quality rule
  rejected a row in these months."
- Gold built before these tables existed shows the "out of date" warning of
  section 6. Rebuilding Gold fixes it.


## 10. Tests

Unit tests build a small DuckDB file in a temporary folder, so they need
neither dbt nor real data. `tests/dashboard_gold.py` writes `fct_trips` and the
two lookup tables, and `build_pipeline_status()` the three status tables; `trip()` fills every column with a default, so a test names
only the columns it is about:

| File | What it checks |
|---|---|
| `tests/unit/test_dashboard_config.py` | The default Gold path and the environment override |
| `tests/unit/test_dashboard_data.py` | A parameterised query; the file is free for a writer after a query; the missing, locked (a second process holds it for writing) and out-of-date messages |
| `tests/unit/test_dashboard_filters.py` | The exact SQL and parameters, and which trips each filter and combination selects |
| `tests/unit/test_dashboard_queries.py` | The query results; a repeated query is not sent to DuckDB; a rebuilt file is; an error is not cached |
| `tests/unit/test_dashboard_sidebar.py` | Zone labels, a half-picked date range, the options the widgets offer, and Reset filters |
| `tests/unit/test_dashboard_charts.py` | Each chart shows the right columns, dollars instead of cents, the shared colour, and the busiest zone and largest payment type on top |
| `tests/unit/test_dashboard_chart_queries.py` | Every chart query worked out by hand on five trips: trips grouped by pickup month across a month boundary, the average per weekday date, the payment filter with the join, unknown zones left out of the rankings, ties, the distance band bounds and rounding, and empty results |
| `tests/unit/test_dashboard_kpis.py` | The six KPIs worked out by hand on four trips, filtered KPIs, no card tip without card trips, the rounding and the display formats |
| `tests/unit/test_dashboard_app.py` | The Trips page with Streamlit's `AppTest`: the Gold period, the six cards, the nine charts, and each message |
| `tests/unit/test_dashboard_status.py` | The status queries (UTC time, rejected share, rules summed over months, an empty month), the rules chart, and the status page: cards, table and chart, no rejections, no build row, and Gold without the status tables |


## 11. Docker

The dashboard has its own image, `infra/docker/dashboard.Dockerfile`, and its
own Compose service, `dashboard`, in the profile `dashboard`. So
`docker compose up` without the profile still starts only RustFS, and the
dashboard starts and stops independently of Dagster.

| Setting | Value | Why |
|---|---|---|
| Gold | `${CITYFLOW_DATA_DIR}/gold` mounted at `/gold`, **read-only** | The folder Dagster writes Gold to. The dashboard only reads it. The folder is mounted, not the file: a Gold build replaces the file, and a file mount would keep showing the old one. |
| `CITYFLOW_DUCKDB_PATH` | `/gold/cityflow.duckdb` | The same file the Dagster services build. |
| S3 keys, RustFS | none | The dashboard reads only Gold (section 2), so it gets no credentials and does not wait for RustFS. |
| Port | `${DASHBOARD_BIND_IP:-127.0.0.1}:${DASHBOARD_PORT:-8501}` | Localhost only by default, like RustFS and Dagster. |
| Health check | `GET http://127.0.0.1:8501/_stcore/health` every 30 s, from Python (the slim image has no curl) | Asks whether Streamlit answers, not whether Gold exists: without Gold the page shows a message (section 6), and restarting the container would not help. |
| User | UID 10003, no root; `no-new-privileges` | Gold files are readable by all (0644), so the dashboard needs no ownership of the Gold folder. |
| Memory | `mem_limit: 1g` | 329 MB measured after the KPIs over 6.5 million trips. |

The image runs Streamlit headless on `0.0.0.0:8501`, sends no usage
statistics, does not look up the machine's public IP at start
(`browser.serverAddress=localhost`), does not watch its files for a reload,
and shows the viewer toolbar only (`client.toolbarMode=viewer`): no "Deploy"
button or other developer options.

**On a development machine.** With Gold in `.local/data/gold/cityflow.duckdb`
(the Dagster services write it there, or copy `dbt/cityflow.duckdb`):

```bash
docker compose --profile dashboard up -d --build dashboard
docker compose --profile dashboard ps        # healthy within about 30 s
```

Open http://127.0.0.1:8501.

Compose checks the variables of every service in `compose.yaml`, also of
services it does not start, so `RUSTFS_ACCESS_KEY` and `RUSTFS_SECRET_KEY`
must have a value even though the dashboard needs neither. On a machine whose
`.env` does not set them, give placeholders for the current shell; RustFS is
not started:

```powershell
$env:RUSTFS_ACCESS_KEY = "unused"; $env:RUSTFS_SECRET_KEY = "unused"
```

**On the VM.** Run the commands in the repository folder on VM 110. Gold is
`/srv/cityflow/gold/cityflow.duckdb`, which the Dagster services build
([`orchestration.md`](orchestration.md), section 10); no new folder and no
`.env` keys are needed.

1. **Start** (or, after a code change, rebuild and restart):

   ```bash
   docker compose --profile dashboard up -d --build dashboard
   docker compose --profile dashboard ps
   ```

2. **Open it.** It listens on `127.0.0.1:8501` on the VM only. From a
   development machine, forward it through SSH and open
   `http://127.0.0.1:8501` there:

   ```bash
   ssh -L 8501:127.0.0.1:8501 <user>@cityflow-dev
   ```

   If port 8501 is busy (a local dashboard), forward another local port
   (`-L <port>:127.0.0.1:8501`). For access over Tailscale, set
   `DASHBOARD_BIND_IP` in `.env` to the VM's Tailscale IP, never `0.0.0.0`.
   One tunnel can forward Dagster and the dashboard together:
   `ssh -L 3000:127.0.0.1:3000 -L 8501:127.0.0.1:8501 <user>@cityflow-dev`.
3. **Logs:** `docker compose logs -f dashboard`.
4. **Stop** the dashboard, keeping RustFS and Dagster running:

   ```bash
   docker compose --profile dashboard stop dashboard
   ```

A Gold build in Dagster needs no dashboard restart: the next page run reads the
new file and the cache misses (section 5). While the build writes the file, the
page shows the "Gold cannot be opened right now" message for a moment.

Checked on a development machine (Docker 29.8): the container becomes
`healthy`; both pages show data; writing to `/gold` fails with "Read-only file
system"; with no Gold file the page shows "No Gold data yet" and the container
stays healthy; a Gold file copied in while it runs is shown at once.

**Image size.** The image is 3.69 GB, because the project has one dependency
list: Dagster and dbt are installed too, though the dashboard does not use
them. A separate dependency group for the dashboard would make it much
smaller, at the cost of changing the Dagster image and the lock file.


## 12. Screenshots

Taken on 2026-12-10 from the Docker service on a development machine, with the
January and February 2025 Gold build.

**Trips, no filter:** the KPIs, the daily and monthly trips and the total
charged per day.

![Trips page without filters](images/dashboard-trips.png)

The other six charts below them:

![Trips page charts without filters](images/dashboard-trips-charts.png)

**Trips, payment type Cash:** every KPI and chart follows the filter. The
average card tip shows "–", because cash trips record no tip, and JFK Airport
becomes the busiest pickup zone.

![Trips page with the Cash filter](images/dashboard-trips-cash.png)

![Trips page charts with the Cash filter](images/dashboard-trips-cash-charts.png)

**Pipeline status:** the last successful build, the rows of each month and the
rows each quality rule rejected.

![Pipeline status page](images/dashboard-pipeline-status.png)


## 13. Next steps

| Step | Issue task |
|---|---|
| Run the dashboard service on the development server (VM 110). It needs Docker access on the VM, which the mentor has. | 7.7 |

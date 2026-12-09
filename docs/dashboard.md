# Dashboard: Streamlit on Gold

**Status:** in progress for AB#7. The application frame and the data access
layer are implemented; the filters, KPIs, charts, the pipeline status page and
the Docker service come next (section 8).

The dashboard is a Streamlit application in the `cityflow.dashboard` package
(`src/cityflow/dashboard/`). It reads **only Gold**
([`gold.md`](gold.md)): the DuckDB file that dbt builds. It never reads Raw,
Bronze, Silver or RustFS, so it needs no S3 credentials.


## 1. Running it

```bash
uv run streamlit run src/cityflow/dashboard/app.py
```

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

A query sums inside DuckDB and returns only its small result: the dashboard
never loads all trips into Python.


## 3. Modules

| Module | Role |
|---|---|
| `src/cityflow/dashboard/app.py` | The page. Shows the Gold period or a message (section 6). |
| `src/cityflow/dashboard/config.py` | Settings from the environment. |
| `src/cityflow/dashboard/data.py` | `run_query`: one read-only query on the Gold file, and `GoldUnavailable` (section 4). |
| `src/cityflow/dashboard/filters.py` | `Filters` and `where_clause` (section 4). |
| `src/cityflow/dashboard/sidebar.py` | The filter widgets and the reset button; returns a `Filters` (section 4). |
| `src/cityflow/dashboard/queries.py` | Cached Gold queries (section 5): `date_range`, `zones`, `payment_types`. |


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
  query that joins a `dim_*` table filters `fct_trips` in a CTE first.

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

The first three are `GoldUnavailable` (`src/cityflow/dashboard/data.py`), shown as a warning.
A missing and a locked file both raise `duckdb.IOException`, so `run_query`
checks that the file exists before it opens it.


## 7. Tests

Unit tests build a small DuckDB file in a temporary folder with only the
tables a test needs, so they need neither dbt nor real data:

| File | What it checks |
|---|---|
| `tests/unit/test_dashboard_config.py` | The default Gold path and the environment override |
| `tests/unit/test_dashboard_data.py` | A parameterised query; the file is free for a writer after a query; the missing, locked (a second process holds it for writing) and out-of-date messages |
| `tests/unit/test_dashboard_filters.py` | The exact SQL and parameters, and which trips each filter and combination selects |
| `tests/unit/test_dashboard_queries.py` | The query results; a repeated query is not sent to DuckDB; a rebuilt file is; an error is not cached |
| `tests/unit/test_dashboard_app.py` | The page with Streamlit's `AppTest`: the Gold period, and each message |


## 8. Next steps

| Step | Issue task |
|---|---|
| Sidebar filters, 6 KPIs and 8 charts | 7.3, 7.4, 7.5 |
| Data quality and pipeline status page | 7.6 |
| Docker image, Compose service, screenshots | 7.7 |

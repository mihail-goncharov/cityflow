"""Gold queries behind the pipeline status page (docs/dashboard.md, section 9).

The pipeline status tables are small (one row per month, or per month and
rule), so these queries take no filters. The results are cached until the
next Gold build (queries.cached_query).
"""

from pathlib import Path

import polars as pl

from cityflow.dashboard.queries import cached_query


def last_build(database: Path) -> pl.DataFrame:
    """The last successful Gold build: one row, built_at in UTC."""
    sql = """
        select timezone('UTC', built_at) as built_at_utc,
               source_months,
               trips,
               first_pickup_date,
               last_pickup_date
        from gold_build
    """
    return cached_query(database, sql, [])


def months(database: Path) -> pl.DataFrame:
    """Each month in Gold: when Silver was processed, and its row counts."""
    sql = """
        select source_month,
               timezone('UTC', processed_at) as processed_at_utc,
               input_rows,
               accepted_rows,
               rejected_rows,
               -- nullif: an empty month has no share instead of a division by zero
               round(100 * rejected_rows / nullif(input_rows, 0), 2) as rejected_percent
        from pipeline_months
        order by source_month
    """
    return cached_query(database, sql, [])


def rejection_rules(database: Path) -> pl.DataFrame:
    """Rows each quality rule rejected over all months, most first.

    Rules that rejected nothing are left out.
    """
    sql = """
        select rule, sum(rejected_rows)::bigint as rejected_rows
        from pipeline_rule_counts
        group by rule
        having sum(rejected_rows) > 0
        order by rejected_rows desc, rule
    """
    return cached_query(database, sql, [])

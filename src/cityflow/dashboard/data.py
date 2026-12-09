"""Read-only access to the Gold DuckDB file (docs/dashboard.md).

Every dashboard query goes through run_query. It opens the file read-only,
runs one query and closes the file at once: DuckDB lets a process write to the
file only while no other process holds it open, so a dashboard that kept the
file open would make the next Gold build in Dagster fail.

DuckDB's errors become one GoldUnavailable with a message for the page, so the
page never shows a traceback and never needs to know DuckDB's error types.
"""

from collections.abc import Sequence
from pathlib import Path

import duckdb
import polars as pl

NO_GOLD = "No Gold data yet. Build Gold with Dagster first (docs/orchestration.md)."
GOLD_BUSY = (
    "Gold cannot be opened right now, most likely because Dagster is rebuilding it. "
    "Try again in a minute."
)
GOLD_OUTDATED = (
    "Gold is out of date: a table the dashboard needs is missing. "
    "Rebuild Gold with Dagster (docs/orchestration.md)."
)


class GoldUnavailable(Exception):
    """Gold cannot be read now. The message is meant for the dashboard page."""


def run_query(database: Path, sql: str, params: Sequence[object] = ()) -> pl.DataFrame:
    """Run one query on the Gold file and return its result.

    Values must be passed in params, as ? placeholders in sql, never pasted
    into the SQL text.
    """
    # A missing file and a locked file both raise duckdb.IOException, so the
    # file is checked first to tell them apart.
    if not database.exists():
        raise GoldUnavailable(NO_GOLD)
    try:
        connection = duckdb.connect(str(database), read_only=True)
    except duckdb.IOException as error:
        raise GoldUnavailable(GOLD_BUSY) from error
    try:
        # DuckDB's type hints say .pl() returns Any; it is a Polars DataFrame.
        result: pl.DataFrame = connection.sql(sql, params=list(params)).pl()
        return result
    except duckdb.CatalogException as error:
        # Gold built before a model the dashboard queries existed.
        raise GoldUnavailable(GOLD_OUTDATED) from error
    finally:
        connection.close()

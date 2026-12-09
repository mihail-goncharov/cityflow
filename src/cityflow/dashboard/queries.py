"""Cached Gold queries for the dashboard (docs/dashboard.md).

Each public function takes the Gold file and calls a cached twin with the
file's modification time as an extra argument. st.cache_data keys its cache on
the arguments, so a new Gold build, which rewrites the file, misses the cache
and loads fresh data at once instead of after the cache expires.

Errors are not cached: a GoldUnavailable reaches the page, and the next run
tries again.
"""

from datetime import date
from pathlib import Path

import polars as pl
import streamlit as st

from cityflow.dashboard.config import Settings
from cityflow.dashboard.data import run_query

# A new Gold build already misses the cache (above); the time limit only
# keeps old entries from piling up in memory.
CACHE_TTL_SECONDS = Settings.cache_ttl_seconds


def gold_version(database: Path) -> float | None:
    """The file's modification time, which every Gold build changes."""
    try:
        return database.stat().st_mtime
    except FileNotFoundError:
        return None


def date_range(database: Path) -> tuple[date, date] | None:
    """The first and last pickup date in Gold, or None if it has no trips."""
    return _date_range(database, gold_version(database))


def zones(database: Path) -> pl.DataFrame:
    """Every TLC zone: location_id, borough, zone, is_unknown_zone."""
    return _zones(database, gold_version(database))


def payment_types(database: Path) -> pl.DataFrame:
    """Every payment type code: payment_type, payment_type_name."""
    return _payment_types(database, gold_version(database))


# The version arguments are unused in the bodies: they exist to be part of
# the cache key. A leading underscore would make Streamlit leave them out.


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def _date_range(database: Path, version: float | None) -> tuple[date, date] | None:
    result = run_query(
        database,
        "select min(pickup_date) as first_date, max(pickup_date) as last_date from fct_trips",
    )
    first_date, last_date = result.row(0)
    if first_date is None:
        return None
    return first_date, last_date


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def _zones(database: Path, version: float | None) -> pl.DataFrame:
    return run_query(
        database,
        "select location_id, borough, zone, is_unknown_zone from dim_zone"
        " order by borough, zone, location_id",
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def _payment_types(database: Path, version: float | None) -> pl.DataFrame:
    return run_query(
        database,
        "select payment_type, payment_type_name from dim_payment_type order by payment_type",
    )

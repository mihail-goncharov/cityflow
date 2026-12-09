"""Cached Gold queries for the dashboard (docs/dashboard.md).

Each public function takes the Gold file and calls a cached twin with the
file's modification time as an extra argument. st.cache_data keys its cache on
the arguments, so a new Gold build, which rewrites the file, misses the cache
and loads fresh data at once instead of after the cache expires.

Errors are not cached: a GoldUnavailable reaches the page, and the next run
tries again.
"""

from dataclasses import dataclass
from datetime import date
from pathlib import Path

import polars as pl
import streamlit as st

from cityflow.dashboard.config import Settings
from cityflow.dashboard.data import run_query
from cityflow.dashboard.filters import Filters, where_clause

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


@dataclass(frozen=True)
class Kpis:
    """The six dashboard KPIs (docs/kpi_dictionary.md, section 6)."""

    trips: int
    total_charged_cents: int
    avg_distance_miles: float
    avg_duration_seconds: float
    avg_fare_cents: int
    # None when the filtered trips include no credit card trip.
    avg_card_tip_cents: int | None


def average_cents(total_cents: int, count: int) -> int:
    """total / count in whole cents, half away from zero, with integers only.

    The same rule as avg_fare_cents in the marts: 2,001 cents over 2 trips is
    1,001, and -2,001 over 2 is -1,001. count must be above 0.
    """
    sign = -1 if total_cents < 0 else 1
    return sign * ((2 * abs(total_cents) + count) // (2 * count))


def kpis(database: Path, filters: Filters) -> Kpis | None:
    """The KPIs over the trips that match the filters, or None if none do."""
    return _kpis(database, gold_version(database), filters)


def cached_query(database: Path, sql: str, params: list[object]) -> pl.DataFrame:
    """Run a Gold query, cached until the next Gold build.

    The SQL text and the parameters are part of the cache key, so different
    queries never share a cached result.
    """
    return _cached_query(database, gold_version(database), sql, tuple(params))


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


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def _kpis(database: Path, version: float | None, filters: Filters) -> Kpis | None:
    where, params = where_clause(filters)
    # where_clause builds only fixed column names and ? placeholders.
    sql = f"""
        with trips as (select * from fct_trips {where})
        select
            count(*) as trips,
            sum(total_amount_cents)::bigint as total_charged_cents,
            avg(trip_distance_miles) as avg_distance_miles,
            avg(trip_duration_seconds) as avg_duration_seconds,
            sum(fare_amount_cents)::bigint as total_fare_cents,
            count(*) filter (where payment_type = 1) as card_trips,
            sum(tip_amount_cents) filter (where payment_type = 1)::bigint as card_tip_cents
        from trips
    """  # noqa: S608
    row = run_query(database, sql, params).row(0, named=True)
    if row["trips"] == 0:
        return None
    return Kpis(
        trips=row["trips"],
        total_charged_cents=row["total_charged_cents"],
        avg_distance_miles=round(row["avg_distance_miles"], 2),
        avg_duration_seconds=round(row["avg_duration_seconds"], 1),
        avg_fare_cents=average_cents(row["total_fare_cents"], row["trips"]),
        avg_card_tip_cents=(
            average_cents(row["card_tip_cents"], row["card_trips"])
            if row["card_trips"]
            else None
        ),
    )


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def _cached_query(
    database: Path, version: float | None, sql: str, params: tuple[object, ...]
) -> pl.DataFrame:
    return run_query(database, sql, params)

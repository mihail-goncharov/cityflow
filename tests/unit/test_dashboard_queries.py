import os
import re
from datetime import date

import duckdb
import pytest
import streamlit as st

from cityflow.dashboard import queries
from cityflow.dashboard.data import NO_GOLD, GoldUnavailable


def build_gold(database, pickup_dates):
    """A small Gold file with the tables the queries read, built without dbt."""
    connection = duckdb.connect(str(database))
    connection.execute("create or replace table fct_trips (pickup_date date)")
    if pickup_dates:  # DuckDB's executemany refuses an empty list.
        connection.executemany("insert into fct_trips values (?)", [(d,) for d in pickup_dates])
    connection.execute(
        "create or replace table dim_zone (location_id integer, borough varchar,"
        " zone varchar, is_unknown_zone boolean)"
    )
    connection.execute(
        "insert into dim_zone values (161, 'Manhattan', 'Midtown Center', false),"
        " (132, 'Queens', 'JFK Airport', false), (264, 'Unknown', 'N/A', true)"
    )
    connection.execute(
        "create or replace table dim_payment_type (payment_type integer, payment_type_name varchar)"
    )
    connection.execute("insert into dim_payment_type values (2, 'Cash'), (1, 'Credit card')")
    connection.close()


@pytest.fixture(autouse=True)
def empty_cache():
    st.cache_data.clear()
    yield
    st.cache_data.clear()


@pytest.fixture
def gold(tmp_path):
    database = tmp_path / "cityflow.duckdb"
    build_gold(database, [date(2025, 1, 31), date(2025, 1, 1), date(2025, 2, 28)])
    return database


@pytest.fixture
def query_count(monkeypatch):
    """Counts the queries that reach DuckDB, that is, cache misses."""
    calls = []

    def counting_run_query(database, sql, params=()):
        calls.append(sql)
        return original(database, sql, params)

    original = queries.run_query
    monkeypatch.setattr(queries, "run_query", counting_run_query)
    return calls


def test_date_range_is_the_first_and_last_pickup_date(gold):
    assert queries.date_range(gold) == (date(2025, 1, 1), date(2025, 2, 28))


def test_date_range_of_gold_without_trips_is_none(tmp_path):
    database = tmp_path / "cityflow.duckdb"
    build_gold(database, [])

    assert queries.date_range(database) is None


def test_zones_are_sorted_by_borough_and_zone(gold):
    assert queries.zones(gold)["location_id"].to_list() == [161, 132, 264]


def test_payment_types_are_sorted_by_code(gold):
    assert queries.payment_types(gold).rows() == [(1, "Credit card"), (2, "Cash")]


def test_a_repeated_query_comes_from_the_cache(gold, query_count):
    queries.zones(gold)
    queries.zones(gold)

    assert len(query_count) == 1


def test_a_new_gold_build_misses_the_cache(gold, query_count):
    assert queries.date_range(gold) == (date(2025, 1, 1), date(2025, 2, 28))

    build_gold(gold, [date(2025, 3, 5)])
    # Make sure the modification time moves even on a coarse file system clock.
    stat = gold.stat()
    os.utime(gold, (stat.st_atime, stat.st_mtime + 10))

    assert queries.date_range(gold) == (date(2025, 3, 5), date(2025, 3, 5))
    assert len(query_count) == 2


def test_an_error_is_not_cached(tmp_path):
    database = tmp_path / "cityflow.duckdb"
    with pytest.raises(GoldUnavailable, match=re.escape(NO_GOLD)):
        queries.payment_types(database)

    # Gold appears after the first build; the next page run must see it.
    build_gold(database, [])

    assert queries.payment_types(database).height == 2

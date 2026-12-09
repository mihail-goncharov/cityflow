from datetime import date

import duckdb
import pytest

from cityflow.dashboard.data import run_query
from cityflow.dashboard.filters import Filters, where_clause

# (pickup_date, pickup zone, drop-off zone, payment type) of each trip.
TRIPS = [
    (date(2025, 1, 1), 132, 161, 1),
    (date(2025, 1, 15), 161, 132, 2),
    (date(2025, 1, 31), 161, 236, 1),
    (date(2025, 2, 1), 236, 161, 4),
]


@pytest.fixture
def gold(tmp_path):
    """A small fct_trips with the filtered columns, built without dbt."""
    database = tmp_path / "cityflow.duckdb"
    connection = duckdb.connect(str(database))
    connection.execute(
        "create table fct_trips (pickup_date date, pickup_location_id integer,"
        " dropoff_location_id integer, payment_type integer)"
    )
    connection.executemany("insert into fct_trips values (?, ?, ?, ?)", TRIPS)
    connection.close()
    return database


def count_trips(gold, filters: Filters) -> int:
    where, params = where_clause(filters)
    result = run_query(gold, f"select count(*) as trips from fct_trips {where}", params)  # noqa: S608
    return int(result.item())


def test_no_filter_gives_no_where_clause():
    assert where_clause(Filters()) == ("", [])


def test_all_filters_become_placeholders_and_parameters():
    filters = Filters(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 31),
        pickup_location_ids=(132, 161),
        dropoff_location_ids=(236,),
        payment_types=(1,),
    )

    sql, params = where_clause(filters)

    assert sql == (
        "where pickup_date >= ? and pickup_date <= ?"
        " and pickup_location_id in (?, ?)"
        " and dropoff_location_id in (?)"
        " and payment_type in (?)"
    )
    assert params == [date(2025, 1, 1), date(2025, 1, 31), 132, 161, 236, 1]


@pytest.mark.parametrize(
    ("filters", "trips"),
    [
        (Filters(), 4),
        # Both dates are inclusive.
        (Filters(start_date=date(2025, 1, 15), end_date=date(2025, 1, 31)), 2),
        (Filters(start_date=date(2025, 2, 1)), 1),
        (Filters(pickup_location_ids=(161,)), 2),
        (Filters(dropoff_location_ids=(161, 132)), 3),
        (Filters(payment_types=(1,)), 2),
        # Filters combine with AND.
        (Filters(pickup_location_ids=(161,), payment_types=(1,)), 1),
        (Filters(end_date=date(2025, 1, 31), dropoff_location_ids=(161,)), 1),
        # Nothing matches: an empty result, not an error.
        (Filters(payment_types=(3,)), 0),
    ],
)
def test_filters_select_the_matching_trips(gold, filters, trips):
    assert count_trips(gold, filters) == trips


def test_filters_can_be_a_cache_key():
    # st.cache_data hashes its arguments, so equal filters must hash equally.
    assert hash(Filters(payment_types=(1, 2))) == hash(Filters(payment_types=(1, 2)))

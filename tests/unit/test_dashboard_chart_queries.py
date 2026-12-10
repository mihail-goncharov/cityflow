from datetime import date

import pytest
import streamlit as st

from cityflow.dashboard import chart_queries as charts
from cityflow.dashboard.filters import Filters
from tests.dashboard_gold import build_gold, trip

MON_6, TUE_7, MON_13 = date(2025, 1, 6), date(2025, 1, 7), date(2025, 1, 13)

# Five trips over 6 to 13 January 2025: two Mondays and one Tuesday.
TRIPS = [
    trip(
        pickup_date=MON_6,
        pickup_hour=8,
        pickup_location_id=161,
        dropoff_location_id=132,
        payment_type=1,
        trip_distance_miles=0.5,
        fare_amount_cents=1000,
        total_amount_cents=1500,
    ),
    trip(
        pickup_date=MON_6,
        pickup_hour=8,
        pickup_location_id=161,
        dropoff_location_id=161,
        payment_type=2,
        trip_distance_miles=1.5,
        fare_amount_cents=2000,
        total_amount_cents=2100,
    ),
    trip(
        pickup_date=TUE_7,
        pickup_hour=23,
        pickup_location_id=132,
        dropoff_location_id=161,
        payment_type=1,
        trip_distance_miles=12.0,
        fare_amount_cents=5001,
        total_amount_cents=6000,
    ),
    # Picked up in zone 264 (Unknown), which no ranking shows.
    trip(
        pickup_date=MON_13,
        pickup_hour=8,
        pickup_location_id=264,
        dropoff_location_id=56,
        payment_type=0,
        trip_distance_miles=25.0,
        fare_amount_cents=7000,
        total_amount_cents=8000,
    ),
    trip(
        pickup_date=MON_13,
        pickup_hour=9,
        pickup_location_id=161,
        dropoff_location_id=132,
        payment_type=1,
        trip_distance_miles=1.0,
        fare_amount_cents=2001,
        total_amount_cents=2500,
    ),
]


@pytest.fixture(autouse=True)
def empty_cache():
    st.cache_data.clear()
    yield
    st.cache_data.clear()


@pytest.fixture
def gold(tmp_path):
    database = tmp_path / "cityflow.duckdb"
    build_gold(database, TRIPS)
    return database


def test_daily_trips(gold):
    assert charts.daily_trips(gold, Filters()).rows() == [
        (MON_6, 2, 3600),
        (TUE_7, 1, 6000),
        (MON_13, 2, 10500),
    ]


def test_daily_trips_follow_the_filters(gold):
    result = charts.daily_trips(gold, Filters(payment_types=(1,)))

    assert result.rows() == [(MON_6, 1, 1500), (TUE_7, 1, 6000), (MON_13, 1, 2500)]


def test_monthly_trips(gold):
    assert charts.monthly_trips(gold, Filters()).rows() == [(date(2025, 1, 1), 5)]


def test_monthly_trips_group_by_the_pickup_month(tmp_path):
    database = tmp_path / "cityflow.duckdb"
    build_gold(
        database,
        [
            trip(pickup_date=date(2025, 1, 31)),
            trip(pickup_date=date(2025, 2, 1)),
            trip(pickup_date=date(2025, 2, 28)),
        ],
    )

    assert charts.monthly_trips(database, Filters()).rows() == [
        (date(2025, 1, 1), 1),
        (date(2025, 2, 1), 2),
    ]


def test_monthly_trips_follow_the_date_filter(tmp_path):
    database = tmp_path / "cityflow.duckdb"
    build_gold(database, [trip(pickup_date=date(2025, 1, 31)), trip(pickup_date=date(2025, 2, 1))])

    result = charts.monthly_trips(database, Filters(start_date=date(2025, 2, 1)))

    assert result.rows() == [(date(2025, 2, 1), 1)]


def test_hourly_trips(gold):
    assert charts.hourly_trips(gold, Filters()).rows() == [(8, 3), (9, 1), (23, 1)]


def test_weekday_trips_are_averaged_per_date(gold):
    result = charts.weekday_trips(gold, Filters())

    # Four Monday trips on two Mondays: 2 per day.
    assert result.select("weekday", "trips", "days", "avg_trips_per_day").rows() == [
        ("Monday", 4, 2, 2.0),
        ("Tuesday", 1, 1, 1.0),
    ]


def test_payment_type_totals_largest_first(gold):
    assert charts.payment_type_totals(gold, Filters()).rows() == [
        ("Credit card", 3, 1500 + 6000 + 2500),
        ("Flex Fare trip", 1, 8000),
        ("Cash", 1, 2100),
    ]


def test_payment_filter_works_with_the_join(gold):
    result = charts.payment_type_totals(gold, Filters(payment_types=(2,)))

    assert result.rows() == [("Cash", 1, 2100)]


def test_top_pickup_zones_leave_out_unknown_zones(gold):
    result = charts.top_pickup_zones(gold, Filters())

    assert result.rows() == [("Midtown Center", "Manhattan", 3), ("JFK Airport", "Queens", 1)]


def test_top_dropoff_zones_break_ties_by_zone_id(gold):
    result = charts.top_dropoff_zones(gold, Filters())

    # JFK Airport (132) and Midtown Center (161) both have 2 trips.
    assert result["zone"].to_list() == ["JFK Airport", "Midtown Center", "Corona"]


def test_fare_by_distance(gold):
    assert charts.fare_by_distance(gold, Filters()).rows() == [
        ("0–1 mi", 1, 1000),
        # 1.0 belongs to 1–2: (2000 + 2001) / 2 = 2000.5, rounded away from zero.
        ("1–2 mi", 2, 2001),
        ("10–20 mi", 1, 5001),
        ("20+ mi", 1, 7000),
    ]


def test_filters_that_match_nothing_give_empty_tables(gold):
    nothing = Filters(payment_types=(4,))

    assert charts.daily_trips(gold, nothing).is_empty()
    assert charts.monthly_trips(gold, nothing).is_empty()
    assert charts.hourly_trips(gold, nothing).is_empty()
    assert charts.weekday_trips(gold, nothing).is_empty()
    assert charts.payment_type_totals(gold, nothing).is_empty()
    assert charts.top_pickup_zones(gold, nothing).is_empty()
    assert charts.fare_by_distance(gold, nothing).is_empty()

from datetime import date

import pytest
import streamlit as st

from cityflow.dashboard.filters import Filters
from cityflow.dashboard.kpi_cards import dollars, dollars_and_cents, minutes
from cityflow.dashboard.queries import Kpis, average_cents, kpis
from tests.dashboard_gold import build_gold, trip

# Four trips whose KPIs are worked out by hand below.
TRIPS = [
    # Two card trips: tips 200 + 301 = 501 cents over 2 trips = 250.5 -> 251.
    trip(
        payment_type=1,
        fare_amount_cents=1000,
        tip_amount_cents=200,
        total_amount_cents=1500,
        trip_distance_miles=1.0,
        trip_duration_seconds=600,
    ),
    trip(
        payment_type=1,
        fare_amount_cents=2001,
        tip_amount_cents=301,
        total_amount_cents=2600,
        trip_distance_miles=2.5,
        trip_duration_seconds=900,
        dropoff_location_id=161,
    ),
    # Cash: no recorded tip.
    trip(
        payment_type=2,
        fare_amount_cents=1500,
        tip_amount_cents=0,
        total_amount_cents=1600,
        trip_distance_miles=3.0,
        trip_duration_seconds=1200,
    ),
    # Flex Fare: has a tip, but is not a card trip.
    trip(
        payment_type=0,
        fare_amount_cents=1000,
        tip_amount_cents=100,
        total_amount_cents=1400,
        trip_distance_miles=0.5,
        trip_duration_seconds=300,
        pickup_date=date(2025, 2, 1),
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


def test_kpis_over_all_trips(gold):
    assert kpis(gold, Filters()) == Kpis(
        trips=4,
        total_charged_cents=1500 + 2600 + 1600 + 1400,
        avg_distance_miles=1.75,  # 7.0 / 4
        avg_duration_seconds=750.0,  # 3000 / 4
        avg_fare_cents=1375,  # 5501 / 4 = 1375.25
        avg_card_tip_cents=251,  # card trips only: 501 / 2 = 250.5
    )


def test_kpis_follow_the_filters(gold):
    result = kpis(gold, Filters(dropoff_location_ids=(161,)))

    assert result is not None
    assert result.trips == 1
    assert result.avg_fare_cents == 2001


def test_without_card_trips_there_is_no_card_tip(gold):
    result = kpis(gold, Filters(payment_types=(2,)))

    assert result is not None
    assert result.trips == 1
    assert result.avg_card_tip_cents is None


def test_filters_that_match_nothing_give_no_kpis(gold):
    assert kpis(gold, Filters(start_date=date(2025, 3, 1))) is None


@pytest.mark.parametrize(
    ("total", "count", "average"),
    [
        (2001, 2, 1001),  # 1000.5 rounds away from zero
        (-2001, 2, -1001),
        (5501, 4, 1375),
        (1000, 3, 333),
    ],
)
def test_average_cents_rounds_half_away_from_zero(total, count, average):
    assert average_cents(total, count) == average


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (dollars(17510432150), "$175,104,322"),
        (dollars(-80050), "-$801"),
        (dollars_and_cents(1801), "$18.01"),
        (dollars_and_cents(5), "$0.05"),
        (dollars_and_cents(-800), "-$8.00"),
        (minutes(894.0), "14.9 min"),
    ],
)
def test_values_are_formatted_for_the_page(value, text):
    assert value == text

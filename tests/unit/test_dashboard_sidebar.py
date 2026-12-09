from datetime import date
from pathlib import Path

import polars as pl
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from cityflow.dashboard import app as app_module
from cityflow.dashboard.sidebar import (
    DATES_KEY,
    DROPOFF_KEY,
    PAYMENT_KEY,
    PICKUP_KEY,
    selected_dates,
    zone_labels,
)
from tests.dashboard_gold import build_gold, trip

APP = Path(app_module.__file__)
FIRST, LAST = date(2025, 1, 1), date(2025, 2, 28)


@pytest.fixture(autouse=True)
def empty_cache():
    st.cache_data.clear()
    yield
    st.cache_data.clear()


@pytest.fixture
def app(monkeypatch, tmp_path) -> AppTest:
    """The page on a small Gold file whose trips run from FIRST to LAST."""
    gold = tmp_path / "cityflow.duckdb"
    build_gold(gold, [trip(pickup_date=day) for day in (FIRST, date(2025, 1, 15), LAST)])
    monkeypatch.setenv("CITYFLOW_DUCKDB_PATH", str(gold))
    app = AppTest.from_file(str(APP)).run()
    assert not app.exception
    return app


def test_zone_labels_name_the_zone_and_its_borough():
    zones = pl.DataFrame(
        {"location_id": [132], "borough": ["Queens"], "zone": ["JFK Airport"]}
    )

    assert zone_labels(zones) == {132: "JFK Airport (Queens)"}


def test_zones_with_the_same_name_get_their_id():
    zones = pl.DataFrame(
        {
            "location_id": [56, 57, 132],
            "borough": ["Queens", "Queens", "Queens"],
            "zone": ["Corona", "Corona", "JFK Airport"],
        }
    )

    assert zone_labels(zones) == {
        56: "Corona (Queens) #56",
        57: "Corona (Queens) #57",
        132: "JFK Airport (Queens)",
    }


@pytest.mark.parametrize(
    ("value", "dates"),
    [
        ((FIRST, LAST), (FIRST, LAST)),
        # The user has picked the start and not yet the end.
        ((FIRST,), (FIRST, None)),
        ((), (None, None)),
        (FIRST, (FIRST, FIRST)),
    ],
)
def test_selected_dates(value, dates):
    assert selected_dates(value) == dates


def test_the_filters_offer_what_gold_holds(app):
    assert app.date_input(key=DATES_KEY).value == (FIRST, LAST)
    assert app.multiselect(key=PICKUP_KEY).value == []
    assert "Corona (Queens) #56" in app.multiselect(key=PICKUP_KEY).options
    assert app.multiselect(key=DROPOFF_KEY).options == app.multiselect(key=PICKUP_KEY).options
    assert app.multiselect(key=PAYMENT_KEY).options == [
        "Flex Fare trip",
        "Credit card",
        "Cash",
        "Dispute",
    ]


def test_reset_brings_back_the_defaults(app):
    app.date_input(key=DATES_KEY).set_value((date(2025, 1, 15), LAST))
    app.multiselect(key=PICKUP_KEY).set_value([132])
    app.multiselect(key=DROPOFF_KEY).set_value([161, 56])
    app.multiselect(key=PAYMENT_KEY).set_value([2])
    app.run()
    assert app.multiselect(key=PICKUP_KEY).value == [132]

    app.button[0].click().run()

    assert not app.exception
    assert app.date_input(key=DATES_KEY).value == (FIRST, LAST)
    assert app.multiselect(key=PICKUP_KEY).value == []
    assert app.multiselect(key=DROPOFF_KEY).value == []
    assert app.multiselect(key=PAYMENT_KEY).value == []

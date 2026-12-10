from datetime import date
from pathlib import Path

import duckdb
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from cityflow.dashboard import app as app_module
from cityflow.dashboard import chart_queries
from cityflow.dashboard.app import NO_MATCH, NO_TRIPS
from cityflow.dashboard.config import Settings
from cityflow.dashboard.data import GOLD_BUSY, GOLD_OUTDATED, NO_GOLD, GoldUnavailable
from cityflow.dashboard.sidebar import PAYMENT_KEY
from tests.dashboard_gold import build_gold, trip

# The page file itself; importing app.py runs nothing (it runs only as __main__).
APP = Path(app_module.__file__)


@pytest.fixture(autouse=True)
def empty_cache():
    st.cache_data.clear()
    yield
    st.cache_data.clear()


def run_app(monkeypatch, database: Path) -> AppTest:
    monkeypatch.setenv("CITYFLOW_DUCKDB_PATH", str(database))
    app = AppTest.from_file(str(APP)).run()
    assert not app.exception
    assert app.title[0].value == Settings.title
    return app


def test_app_with_gold_shows_its_period_kpis_and_charts(monkeypatch, tmp_path):
    gold = tmp_path / "cityflow.duckdb"
    build_gold(gold, [trip(pickup_date=date(2025, 2, 28)), trip(pickup_date=date(2025, 1, 1))])

    app = run_app(monkeypatch, gold)

    assert any("1 Jan 2025 to 28 Feb 2025" in caption.value for caption in app.caption)
    assert [metric.label for metric in app.metric] == [
        "Trips",
        "Total charged",
        "Average distance",
        "Average duration",
        "Average fare",
        "Average card tip",
    ]
    assert app.metric[0].value == "2"
    assert len(app.get("plotly_chart")) == 9
    assert not app.warning


def test_filters_that_match_no_trip_show_a_message_instead_of_kpis(monkeypatch, tmp_path):
    gold = tmp_path / "cityflow.duckdb"
    build_gold(gold, [trip(payment_type=1)])
    app = run_app(monkeypatch, gold)

    app.multiselect(key=PAYMENT_KEY).set_value([2]).run()

    assert not app.exception
    assert app.info[0].value == NO_MATCH
    assert not app.metric
    assert not app.get("plotly_chart")


def test_app_without_gold_says_so(monkeypatch, tmp_path):
    app = run_app(monkeypatch, tmp_path / "missing.duckdb")

    assert app.warning[0].value == NO_GOLD


def test_app_with_outdated_gold_says_so(monkeypatch, tmp_path):
    gold = tmp_path / "cityflow.duckdb"
    duckdb.connect(str(gold)).close()  # a database without fct_trips

    app = run_app(monkeypatch, gold)

    assert app.warning[0].value == GOLD_OUTDATED


def test_app_with_gold_without_trips_says_so(monkeypatch, tmp_path):
    gold = tmp_path / "cityflow.duckdb"
    build_gold(gold, [])

    app = run_app(monkeypatch, gold)

    assert app.info[0].value == NO_TRIPS


def test_gold_that_turns_busy_before_the_charts_shows_a_warning(monkeypatch, tmp_path):
    gold = tmp_path / "cityflow.duckdb"
    build_gold(gold, [trip()])

    # Dagster starts rebuilding Gold after the KPIs were read.
    def busy(database, filters):
        raise GoldUnavailable(GOLD_BUSY)

    monkeypatch.setattr(chart_queries, "daily_trips", busy)
    app = run_app(monkeypatch, gold)

    assert len(app.metric) == 6
    assert app.warning[0].value == GOLD_BUSY
    assert not app.get("plotly_chart")

from datetime import date
from pathlib import Path

import duckdb
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from cityflow.dashboard import app as app_module
from cityflow.dashboard.app import NO_TRIPS
from cityflow.dashboard.config import Settings
from cityflow.dashboard.data import GOLD_OUTDATED, NO_GOLD

# The page file itself; importing app.py runs nothing (it runs only as __main__).
APP = Path(app_module.__file__)


@pytest.fixture(autouse=True)
def empty_cache():
    st.cache_data.clear()
    yield
    st.cache_data.clear()


def build_gold(database: Path, pickup_dates: list[date]) -> None:
    """A Gold file with only the column the page reads so far."""
    connection = duckdb.connect(str(database))
    connection.execute("create table fct_trips (pickup_date date)")
    for pickup_date in pickup_dates:
        connection.execute("insert into fct_trips values (?)", [pickup_date])
    connection.close()


def run_app(monkeypatch, database: Path) -> AppTest:
    monkeypatch.setenv("CITYFLOW_DUCKDB_PATH", str(database))
    app = AppTest.from_file(str(APP)).run()
    assert not app.exception
    assert app.title[0].value == Settings.title
    return app


def test_app_with_gold_shows_its_period(monkeypatch, tmp_path):
    gold = tmp_path / "cityflow.duckdb"
    build_gold(gold, [date(2025, 2, 28), date(2025, 1, 1)])

    app = run_app(monkeypatch, gold)

    assert "from 1 Jan 2025 to 28 Feb 2025" in app.success[0].value
    assert not app.warning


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

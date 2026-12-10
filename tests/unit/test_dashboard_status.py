from datetime import date, datetime

import duckdb
import polars as pl
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from cityflow.dashboard import charts, status_queries
from cityflow.dashboard.data import GOLD_OUTDATED
from cityflow.dashboard.status_page import NO_BUILD, NO_REJECTIONS
from tests.dashboard_gold import build_gold, build_pipeline_status, trip

# Two months: January rejected 30 of 1,000 rows, February nothing.
MONTHS = [("2025-01", 1000, 30), ("2025-02", 500, 0)]
RULE_COUNTS = [
    ("2025-01", "fare_not_positive", 20),
    ("2025-01", "distance_not_positive", 15),  # 5 rows broke both rules
    ("2025-01", "unknown_vendor", 0),
    ("2025-02", "fare_not_positive", 0),
    ("2025-02", "distance_not_positive", 0),
    ("2025-02", "unknown_vendor", 0),
]


@pytest.fixture(autouse=True)
def empty_cache():
    st.cache_data.clear()
    yield
    st.cache_data.clear()


@pytest.fixture
def gold(tmp_path):
    database = tmp_path / "cityflow.duckdb"
    build_gold(database, [trip(pickup_date=date(2025, 1, 3)), trip(pickup_date=date(2025, 2, 27))])
    build_pipeline_status(database, MONTHS, RULE_COUNTS)
    return database


def show_status_page(monkeypatch, database) -> AppTest:
    """Run only the pipeline status page, as the app's navigation would."""

    def page() -> None:
        from cityflow.dashboard.app import pipeline_status

        pipeline_status()

    monkeypatch.setenv("CITYFLOW_DUCKDB_PATH", str(database))
    app = AppTest.from_function(page).run()
    assert not app.exception
    return app


def test_last_build_is_in_utc(gold):
    build = status_queries.last_build(gold).row(0, named=True)

    assert build["built_at_utc"] == datetime(2026, 12, 9, 14, 5)
    assert build["source_months"] == "2025-01, 2025-02"
    assert build["trips"] == 2


def test_months_have_their_rejected_share(gold):
    months = status_queries.months(gold)

    assert months["source_month"].to_list() == ["2025-01", "2025-02"]
    assert months["accepted_rows"].to_list() == [970, 500]
    assert months["rejected_percent"].to_list() == [3.0, 0.0]


def test_an_empty_month_has_no_rejected_share(tmp_path):
    database = tmp_path / "cityflow.duckdb"
    build_gold(database, [])
    build_pipeline_status(database, [("2025-01", 0, 0)], [])

    assert status_queries.months(database)["rejected_percent"].to_list() == [None]


def test_rules_are_summed_over_months_and_unused_rules_left_out(gold):
    rules = status_queries.rejection_rules(gold)

    assert rules.rows() == [("fare_not_positive", 20), ("distance_not_positive", 15)]


def test_rules_chart_puts_the_rule_that_rejected_most_on_top():
    rules = pl.DataFrame(
        {"rule": ["fare_not_positive", "unknown_vendor"], "rejected_rows": [20, 3]}
    )

    figure = charts.rules_chart(rules)

    assert figure.data[0].orientation == "h"
    assert list(figure.data[0].y) == ["fare_not_positive", "unknown_vendor"]
    assert figure.layout.yaxis.autorange == "reversed"
    assert figure.data[0].marker.color == charts.COLOR


def test_status_page_shows_the_build_the_months_and_the_rules(monkeypatch, gold):
    app = show_status_page(monkeypatch, gold)

    assert [(metric.label, metric.value) for metric in app.metric] == [
        ("Last successful build", "09 Dec 2026 14:05 UTC"),
        ("Months in Gold", "2"),
        ("Trips in Gold", "2"),
        ("Rows rejected", "30 of 1,500"),
    ]
    assert any("3 Jan 2025 to 27 Feb 2025" in caption.value for caption in app.caption)
    assert app.dataframe[0].value["Month"].to_list() == ["2025-01", "2025-02"]
    assert len(app.get("plotly_chart")) == 1
    assert not app.warning


def test_status_page_without_rejections_says_so(monkeypatch, tmp_path):
    database = tmp_path / "cityflow.duckdb"
    build_gold(database, [trip()])
    build_pipeline_status(database, [("2025-01", 1, 0)], [("2025-01", "fare_not_positive", 0)])

    app = show_status_page(monkeypatch, database)

    assert app.info[0].value == NO_REJECTIONS
    assert not app.get("plotly_chart")


def test_status_page_without_a_build_row_says_so(monkeypatch, gold):
    connection = duckdb.connect(str(gold))
    connection.execute("delete from gold_build")
    connection.close()

    app = show_status_page(monkeypatch, gold)

    assert app.info[0].value == NO_BUILD
    assert not app.metric


def test_status_page_on_gold_built_before_the_status_tables(monkeypatch, tmp_path):
    database = tmp_path / "cityflow.duckdb"
    build_gold(database, [trip()])  # trips, but no pipeline status tables

    app = show_status_page(monkeypatch, database)

    assert app.warning[0].value == GOLD_OUTDATED

"""Cityflow dashboard. Run: uv run streamlit run src/cityflow/dashboard/app.py"""

import streamlit as st

from cityflow.dashboard import queries
from cityflow.dashboard.charts import render_charts
from cityflow.dashboard.config import load_settings
from cityflow.dashboard.data import GoldUnavailable
from cityflow.dashboard.kpi_cards import render_kpis
from cityflow.dashboard.sidebar import render_filters

NO_TRIPS = "Gold has no trips yet. Build Gold from at least one published Silver month."
NO_MATCH = "No trips match these filters. Change or reset the filters in the sidebar."


def main() -> None:
    settings = load_settings()
    st.set_page_config(page_title=settings.title, page_icon="🚕", layout="wide")
    st.title(settings.title)
    st.caption("NYC Yellow Taxi trips from Gold layer")

    # Gold is missing, being rebuilt or out of date: say so instead of a traceback.
    try:
        period = queries.date_range(settings.duckdb_path)
        if period is None:
            st.info(NO_TRIPS)
            return
        # The filters need Gold's period for the date range, so they come after it.
        filters = render_filters(settings.duckdb_path, period)
        kpis = queries.kpis(settings.duckdb_path, filters)
    except GoldUnavailable as error:
        st.warning(str(error))
        return

    first, last = period
    st.caption(f"Gold covers {first.day} {first:%b %Y} to {last.day} {last:%b %Y}.")
    if kpis is None:
        st.info(NO_MATCH)
        return
    render_kpis(kpis)

    # Dagster can start rebuilding Gold between the KPIs and the charts.
    try:
        render_charts(settings.duckdb_path, filters)
    except GoldUnavailable as error:
        st.warning(str(error))


# Streamlit runs this file as __main__; importing it (in tests) runs nothing.
if __name__ == "__main__":
    main()

"""Cityflow dashboard. Run: uv run streamlit run src/cityflow/dashboard/app.py"""

import streamlit as st

from cityflow.dashboard import queries
from cityflow.dashboard.config import load_settings
from cityflow.dashboard.data import GoldUnavailable
from cityflow.dashboard.sidebar import render_filters

NO_TRIPS = "Gold has no trips yet. Build Gold from at least one published Silver month."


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
        # The KPIs and charts (later steps) use the Filters it returns.
        render_filters(settings.duckdb_path, period)
    except GoldUnavailable as error:
        st.warning(str(error))
        return
    first, last = period
    st.success(
        f"Gold has trips from {first.day} {first:%b %Y} to {last.day} {last:%b %Y}. "
        "KPIs and charts come in later steps."
    )


# Streamlit runs this file as __main__; importing it (in tests) runs nothing.
if __name__ == "__main__":
    main()

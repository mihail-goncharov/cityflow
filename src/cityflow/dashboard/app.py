"""Cityflow dashboard. Run: uv run streamlit run src/cityflow/dashboard/app.py"""

import streamlit as st

from cityflow.dashboard import queries
from cityflow.dashboard.config import load_settings
from cityflow.dashboard.data import GoldUnavailable

NO_TRIPS = "Gold has no trips yet. Build Gold from at least one published Silver month."


def main() -> None:
    settings = load_settings()
    st.set_page_config(page_title=settings.title, page_icon="🚕", layout="wide")
    st.title(settings.title)
    st.caption("NYC Yellow Taxi trips from Gold layer")

    with st.sidebar:
        st.header("Filters")
        st.caption("Filters come in a later step.")

    # Gold is missing, being rebuilt or out of date: say so instead of a traceback.
    try:
        period = queries.date_range(settings.duckdb_path)
    except GoldUnavailable as error:
        st.warning(str(error))
        return
    if period is None:
        st.info(NO_TRIPS)
        return
    first, last = period
    st.success(
        f"Gold has trips from {first.day} {first:%b %Y} to {last.day} {last:%b %Y}. "
        "KPIs and charts come in later steps."
    )


# Streamlit runs this file as __main__; importing it (in tests) runs nothing.
if __name__ == "__main__":
    main()

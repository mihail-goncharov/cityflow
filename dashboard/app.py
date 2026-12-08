"""Cityflow dashboard. Run: uv run python -m streamlit run dashboard/app.py"""

import streamlit as st

from dashboard.config import load_settings


def main() -> None:
    settings = load_settings()
    st.set_page_config(page_title=settings.title, page_icon="🚕", layout="wide")
    st.title(settings.title)
    st.caption("NYC Yellow Taxi trips from Gold layer")

    with st.sidebar:
        st.header("Filters")
        st.caption("Filters come in a later step.")

    if not settings.duckdb_path.exists():
        st.info("No Gold data yet. Build Gold with Dagster first (docs/orchestration.md).")
        return
    st.success("Gold database found. KPIs and charts come in later steps.")


main()
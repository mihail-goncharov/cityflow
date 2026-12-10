"""The pipeline status page (docs/dashboard.md, section 9).

It shows what the last successful Gold build holds and how the quality rules
treated each month, from the pipeline status tables in Gold (docs/gold.md).
Like the rest of the dashboard it reads only Gold.
"""

from pathlib import Path

import streamlit as st

from cityflow.dashboard import status_queries
from cityflow.dashboard.charts import rules_chart

NO_BUILD = "Gold has no successful build yet. Build Gold with Dagster first."
NO_REJECTIONS = "No quality rule rejected a row in these months."
BUILD_HELP = (
    "When the last Gold build whose tests all passed finished. A build whose "
    "tests fail leaves this time unchanged."
)
# Thousands separators, as on the cards: 3,475,226 instead of 3475226.
ROW_COUNT = st.column_config.NumberColumn(format="localized")
MONTH_COLUMNS = {
    "source_month": "Month",
    "processed_at_utc": "Silver processed (UTC)",
    "input_rows": "Input rows",
    "accepted_rows": "Accepted rows",
    "rejected_rows": "Rejected rows",
    "rejected_percent": "Rejected (%)",
}


def render_status(database: Path) -> None:
    """The last build, the rows of each month and the rules that rejected most."""
    build = status_queries.last_build(database)
    if build.is_empty():
        st.info(NO_BUILD)
        return
    last = build.row(0, named=True)
    months = status_queries.months(database)
    input_rows = months["input_rows"].sum()
    rejected_rows = months["rejected_rows"].sum()

    columns = st.columns(4)
    columns[0].metric(
        "Last successful build", f"{last['built_at_utc']:%d %b %Y %H:%M} UTC", help=BUILD_HELP
    )
    columns[1].metric("Months in Gold", months.height)
    columns[2].metric("Trips in Gold", f"{last['trips']:,}")
    columns[3].metric("Rows rejected", f"{rejected_rows:,} of {input_rows:,}")

    if last["first_pickup_date"] is not None:
        first, end = last["first_pickup_date"], last["last_pickup_date"]
        st.caption(
            f"Months {last['source_months']}: pickups from "
            f"{first.day} {first:%b %Y} to {end.day} {end:%b %Y}."
        )

    st.subheader("Rows per month")
    st.dataframe(
        months.rename(MONTH_COLUMNS),
        hide_index=True,
        column_config={
            "Input rows": ROW_COUNT,
            "Accepted rows": ROW_COUNT,
            "Rejected rows": ROW_COUNT,
        },
    )

    rules = status_queries.rejection_rules(database)
    if rules.is_empty():
        st.info(NO_REJECTIONS)
    else:
        st.plotly_chart(rules_chart(rules), width="stretch")

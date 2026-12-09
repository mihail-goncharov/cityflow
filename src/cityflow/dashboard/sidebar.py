"""The sidebar filters (docs/dashboard.md, section 4).

The widgets offer what Gold holds: the dates between its first and last pickup
date, every TLC zone and every payment type. render_filters turns the choices
into one Filters, which every KPI and chart query uses.
"""

from collections import Counter
from datetime import date
from pathlib import Path

import polars as pl
import streamlit as st

from cityflow.dashboard import queries
from cityflow.dashboard.filters import Filters

DATES_KEY = "filter_dates"
PICKUP_KEY = "filter_pickup_zones"
DROPOFF_KEY = "filter_dropoff_zones"
PAYMENT_KEY = "filter_payment_types"
FILTER_KEYS = (DATES_KEY, PICKUP_KEY, DROPOFF_KEY, PAYMENT_KEY)


def zone_labels(zones: pl.DataFrame) -> dict[int, str]:
    """A label per zone ID: "Zone (Borough)".

    Zone names are not unique (56 and 57 are both "Corona" in Queens), so a
    label that two zones share gets the ID added, and every option stays
    distinguishable.
    """
    labels = {
        row["location_id"]: f"{row['zone']} ({row['borough']})"
        for row in zones.iter_rows(named=True)
    }
    shared = {label for label, count in Counter(labels.values()).items() if count > 1}
    return {
        location_id: f"{label} #{location_id}" if label in shared else label
        for location_id, label in labels.items()
    }


def selected_dates(value: object) -> tuple[date | None, date | None]:
    """The start and end date from the date range widget's value.

    While the user is picking a range, the widget holds only the start date,
    so the filter is "from that date on" until the end date is picked. A
    cleared widget filters no dates.
    """
    if isinstance(value, date):
        return value, value
    dates = tuple(value) if isinstance(value, tuple | list) else ()
    if len(dates) == 2:
        return dates[0], dates[1]
    if len(dates) == 1:
        return dates[0], None
    return None, None


def reset_filters() -> None:
    """Forget every filter choice, so the widgets show their defaults again.

    Runs as the button's on_click callback, before the next page run draws
    the widgets: Streamlit does not allow changing a widget's state after the
    widget is drawn.
    """
    for key in FILTER_KEYS:
        st.session_state.pop(key, None)


def render_filters(database: Path, period: tuple[date, date]) -> Filters:
    """Draw the filters in the sidebar and return the current choices."""
    first, last = period
    labels = zone_labels(queries.zones(database))
    payment_names = dict(queries.payment_types(database).iter_rows())

    with st.sidebar:
        st.header("Filters")
        dates = st.date_input(
            "Pickup dates",
            value=(first, last),
            min_value=first,
            max_value=last,
            key=DATES_KEY,
        )
        pickups = st.multiselect(
            "Pickup zones",
            options=list(labels),
            format_func=labels.__getitem__,
            placeholder="All zones",
            key=PICKUP_KEY,
        )
        dropoffs = st.multiselect(
            "Drop-off zones",
            options=list(labels),
            format_func=labels.__getitem__,
            placeholder="All zones",
            key=DROPOFF_KEY,
        )
        payments = st.multiselect(
            "Payment types",
            options=list(payment_names),
            format_func=payment_names.__getitem__,
            placeholder="All payment types",
            key=PAYMENT_KEY,
        )
        st.button("Reset filters", on_click=reset_filters)

    start_date, end_date = selected_dates(dates)
    return Filters(
        start_date=start_date,
        end_date=end_date,
        pickup_location_ids=tuple(pickups),
        dropoff_location_ids=tuple(dropoffs),
        payment_types=tuple(payments),
    )

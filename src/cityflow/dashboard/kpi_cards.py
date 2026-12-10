"""The row of KPI cards (docs/kpi_dictionary.md, section 6).

Gold keeps money in integer cents and time in seconds; turning them into
dollars and minutes is a display decision, made here and nowhere else.
"""

import streamlit as st

from cityflow.dashboard.queries import Kpis, average_cents

NOT_REVENUE = (
    "What passengers were charged: fare, surcharges, taxes, tolls and card tips. "
    "Not revenue: cash tips are not recorded, and adjustments can be negative."
)
CARD_TIP_HELP = (
    "Average tip on credit card trips. Cash tips are not recorded, so cash and "
    "Flex Fare trips are left out."
)
NO_CARD_TRIPS = "–"


def dollars(cents: int) -> str:
    """Whole dollars, half away from zero: 17510432150 -> "$175,104,322"."""
    whole = average_cents(cents, 100)  # cents / 100, rounded like every money average
    sign = "-" if whole < 0 else ""
    return f"{sign}${abs(whole):,}"


def dollars_and_cents(cents: int) -> str:
    """Dollars to the cent: 1801 -> "$18.01"."""
    sign = "-" if cents < 0 else ""
    return f"{sign}${abs(cents) // 100:,}.{abs(cents) % 100:02d}"


def minutes(seconds: float) -> str:
    """Minutes with one decimal: 894.0 -> "14.9 min"."""
    return f"{seconds / 60:.1f} min"


def render_kpis(kpis: Kpis) -> None:
    """Six cards in two rows of three, so long dollar amounts have room."""
    top = st.columns(3)
    top[0].metric("Trips", f"{kpis.trips:,}")
    top[1].metric("Total charged", dollars(kpis.total_charged_cents), help=NOT_REVENUE)
    top[2].metric("Average distance", f"{kpis.avg_distance_miles:.2f} mi")
    bottom = st.columns(3)
    bottom[0].metric("Average duration", minutes(kpis.avg_duration_seconds))
    bottom[1].metric("Average fare", dollars_and_cents(kpis.avg_fare_cents))
    bottom[2].metric(
        "Average card tip",
        NO_CARD_TRIPS
        if kpis.avg_card_tip_cents is None
        else dollars_and_cents(kpis.avg_card_tip_cents),
        help=CARD_TIP_HELP,
    )

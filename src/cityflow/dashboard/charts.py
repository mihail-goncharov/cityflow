"""The nine dashboard charts (docs/kpi_dictionary.md, section 7).

Each chart function takes a table from chart_queries and returns a Plotly
figure. Every chart shows one measure, so they all use one colour and need
no legend. render_charts puts them on the page.
"""

from pathlib import Path

import plotly.express as px
import plotly.graph_objects as go
import polars as pl
import streamlit as st

from cityflow.dashboard import chart_queries
from cityflow.dashboard.filters import Filters

COLOR = "#257de0"


def _finish(figure: go.Figure, title: str) -> go.Figure:
    """The look every chart shares: one colour, thin bars with rounded ends, thin lines."""
    figure.update_traces(marker_color=COLOR, selector={"type": "bar"})
    figure.update_traces(line_color=COLOR, line_width=2, selector={"type": "scatter"})
    figure.update_layout(title=title, bargap=0.4, barcornerradius=4)
    return figure


def daily_trips_chart(data: pl.DataFrame) -> go.Figure:
    figure = px.line(
        data,
        x="pickup_date",
        y="trips",
        labels={"pickup_date": "Pickup date", "trips": "Trips"},
    )
    return _finish(figure, "Daily trips")


def monthly_trips_chart(data: pl.DataFrame) -> go.Figure:
    # "Jan 2025" as text: a date axis would put ticks between the months.
    data = data.with_columns(month_name=pl.col("month").dt.strftime("%b %Y"))
    figure = px.bar(
        data,
        x="month_name",
        y="trips",
        labels={"month_name": "Pickup month", "trips": "Trips"},
    )
    return _finish(figure, "Monthly trips")


def daily_charged_chart(data: pl.DataFrame) -> go.Figure:
    data = data.with_columns(dollars=pl.col("total_charged_cents") / 100)
    figure = px.line(
        data,
        x="pickup_date",
        y="dollars",
        labels={"pickup_date": "Pickup date", "dollars": "Total charged ($)"},
    )
    return _finish(figure, "Total charged per day (not revenue)")


def hourly_chart(data: pl.DataFrame) -> go.Figure:
    figure = px.bar(
        data,
        x="pickup_hour",
        y="trips",
        labels={"pickup_hour": "Pickup hour", "trips": "Trips"},
    )
    figure.update_xaxes(dtick=2)
    return _finish(figure, "Trips by hour of day")


def weekday_chart(data: pl.DataFrame) -> go.Figure:
    figure = px.bar(
        data,
        x="weekday",
        y="avg_trips_per_day",
        labels={"weekday": "Day of week", "avg_trips_per_day": "Average trips per day"},
    )
    return _finish(figure, "Average trips per day by day of week")


def payment_chart(data: pl.DataFrame) -> go.Figure:
    data = data.with_columns(dollars=pl.col("total_charged_cents") / 100)
    figure = px.bar(
        data,
        x="dollars",
        y="payment_type_name",
        orientation="h",
        labels={"dollars": "Total charged ($)", "payment_type_name": "Payment type"},
    )
    figure.update_yaxes(autorange="reversed")  # the largest total on top
    return _finish(figure, "Total charged by payment type (not revenue)")


def zones_chart(data: pl.DataFrame, title: str) -> go.Figure:
    data = data.with_columns(zone_name=pl.col("zone") + " (" + pl.col("borough") + ")")
    figure = px.bar(
        data,
        x="trips",
        y="zone_name",
        orientation="h",
        labels={"trips": "Trips", "zone_name": "Zone"},
    )
    figure.update_yaxes(autorange="reversed")  # the busiest zone on top
    return _finish(figure, title)


def distance_chart(data: pl.DataFrame) -> go.Figure:
    data = data.with_columns(dollars=pl.col("avg_fare_cents") / 100)
    figure = px.bar(
        data,
        x="distance_band",
        y="dollars",
        labels={"distance_band": "Trip distance", "dollars": "Average fare ($)"},
    )
    return _finish(figure, "Average fare by trip distance")


def rules_chart(data: pl.DataFrame) -> go.Figure:
    """For the pipeline status page: rows each quality rule rejected."""
    figure = px.bar(
        data,
        x="rejected_rows",
        y="rule",
        orientation="h",
        labels={"rejected_rows": "Rejected rows", "rule": "Quality rule"},
    )
    figure.update_yaxes(autorange="reversed")  # the rule that rejected most on top
    return _finish(figure, "Rows rejected by each quality rule")


def render_charts(database: Path, filters: Filters) -> None:
    """Query the data for the nine charts and draw them.

    The daily trips come first, beside the monthly trips (which have only a
    few bars, so their chart is half as wide), then the total charged per day
    across the page; the other charts follow two per row.
    """
    daily = chart_queries.daily_trips(database, filters)
    left, right = st.columns([2, 1])
    left.plotly_chart(daily_trips_chart(daily), width="stretch")
    right.plotly_chart(
        monthly_trips_chart(chart_queries.monthly_trips(database, filters)), width="stretch"
    )
    st.plotly_chart(daily_charged_chart(daily), width="stretch")

    rows = [
        (
            hourly_chart(chart_queries.hourly_trips(database, filters)),
            weekday_chart(chart_queries.weekday_trips(database, filters)),
        ),
        (
            zones_chart(chart_queries.top_pickup_zones(database, filters), "Top 10 pickup zones"),
            zones_chart(
                chart_queries.top_dropoff_zones(database, filters), "Top 10 drop-off zones"
            ),
        ),
        (
            payment_chart(chart_queries.payment_type_totals(database, filters)),
            distance_chart(chart_queries.fare_by_distance(database, filters)),
        ),
    ]
    for left_chart, right_chart in rows:
        left, right = st.columns(2)
        left.plotly_chart(left_chart, width="stretch")
        right.plotly_chart(right_chart, width="stretch")

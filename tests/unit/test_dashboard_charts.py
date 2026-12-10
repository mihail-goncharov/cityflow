from datetime import date

import polars as pl

from cityflow.dashboard import charts


def test_daily_charts_are_lines_over_the_dates():
    daily = pl.DataFrame(
        {
            "pickup_date": [date(2025, 1, 1), date(2025, 1, 2)],
            "trips": [10, 12],
            "total_charged_cents": [15000, 18050],
        }
    )

    trips = charts.daily_trips_chart(daily)
    charged = charts.daily_charged_chart(daily)

    assert trips.data[0].type == "scatter"
    assert list(trips.data[0].y) == [10, 12]
    # Money is shown in dollars, and the title says it is not revenue.
    assert list(charged.data[0].y) == [150.0, 180.5]
    assert "not revenue" in charged.layout.title.text


def test_monthly_chart_names_the_months():
    monthly = pl.DataFrame({"month": [date(2025, 1, 1), date(2025, 2, 1)], "trips": [5, 7]})

    figure = charts.monthly_trips_chart(monthly)

    assert figure.data[0].type == "bar"
    assert list(figure.data[0].x) == ["Jan 2025", "Feb 2025"]
    assert list(figure.data[0].y) == [5, 7]
    assert figure.layout.title.text == "Monthly trips"


def test_bar_charts_use_the_one_colour():
    hourly = pl.DataFrame({"pickup_hour": [8, 9], "trips": [3, 1]})

    figure = charts.hourly_chart(hourly)

    assert figure.data[0].type == "bar"
    assert figure.data[0].marker.color == charts.COLOR
    assert figure.layout.title.text == "Trips by hour of day"


def test_weekday_chart_shows_the_average_per_day():
    weekdays = pl.DataFrame({"weekday": ["Monday", "Tuesday"], "avg_trips_per_day": [2.0, 1.0]})

    figure = charts.weekday_chart(weekdays)

    assert list(figure.data[0].x) == ["Monday", "Tuesday"]
    assert list(figure.data[0].y) == [2.0, 1.0]


def test_zones_chart_names_zone_and_borough_busiest_on_top():
    zones = pl.DataFrame(
        {
            "zone": ["Midtown Center", "JFK Airport"],
            "borough": ["Manhattan", "Queens"],
            "trips": [3, 1],
        }
    )

    figure = charts.zones_chart(zones, "Top 10 pickup zones")

    assert figure.data[0].orientation == "h"
    assert list(figure.data[0].y) == ["Midtown Center (Manhattan)", "JFK Airport (Queens)"]
    assert figure.layout.yaxis.autorange == "reversed"


def test_payment_chart_shows_dollars_per_payment_type():
    payments = pl.DataFrame(
        {
            "payment_type_name": ["Credit card", "Cash"],
            "trips": [3, 1],
            "total_charged_cents": [10000, 2100],
        }
    )

    figure = charts.payment_chart(payments)

    assert list(figure.data[0].y) == ["Credit card", "Cash"]
    assert list(figure.data[0].x) == [100.0, 21.0]


def test_distance_chart_shows_the_average_fare_in_dollars():
    bands = pl.DataFrame(
        {"distance_band": ["0–1 mi", "1–2 mi"], "trips": [1, 2], "avg_fare_cents": [1000, 2001]}
    )

    figure = charts.distance_chart(bands)

    assert list(figure.data[0].x) == ["0–1 mi", "1–2 mi"]
    assert list(figure.data[0].y) == [10.0, 20.01]

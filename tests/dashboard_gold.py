"""A small Gold DuckDB file for the dashboard tests, built without dbt.

It has the tables the dashboard reads, with the same column names and types as
the dbt models (docs/gold.md). Trips are written with trip(), which fills
every column with a default so a test names only what it is about.
"""

from datetime import date
from pathlib import Path
from typing import Any

import duckdb

FCT_TRIPS_COLUMNS = {
    "source_month": "varchar",
    "source_row_id": "bigint",
    "pickup_date": "date",
    "pickup_hour": "tinyint",
    "pickup_location_id": "integer",
    "dropoff_location_id": "integer",
    "payment_type": "bigint",
    "trip_distance_miles": "double",
    "trip_duration_seconds": "bigint",
    "fare_amount_cents": "bigint",
    "tip_amount_cents": "bigint",
    "total_amount_cents": "bigint",
}

# Only ? placeholders are added to the text; the values are parameters.
INSERT_TRIP = f"insert into fct_trips values ({', '.join('?' for _ in FCT_TRIPS_COLUMNS)})"  # noqa: S608

# Zones 56 and 57 share the name "Corona" in the TLC lookup.
ZONES = [
    (56, "Queens", "Corona", False),
    (57, "Queens", "Corona", False),
    (132, "Queens", "JFK Airport", False),
    (161, "Manhattan", "Midtown Center", False),
    (264, "Unknown", "N/A", True),
]
PAYMENT_TYPES = [(0, "Flex Fare trip"), (1, "Credit card"), (2, "Cash"), (4, "Dispute")]


def trip(**overrides: Any) -> dict[str, Any]:
    """One fct_trips row: a 10-minute card trip from Midtown to JFK on 15 January."""
    row: dict[str, Any] = {
        "pickup_date": date(2025, 1, 15),
        "pickup_hour": 10,
        "pickup_location_id": 161,
        "dropoff_location_id": 132,
        "payment_type": 1,
        "trip_distance_miles": 2.0,
        "trip_duration_seconds": 600,
        "fare_amount_cents": 1000,
        "tip_amount_cents": 200,
        "total_amount_cents": 1500,
    }
    row.update(overrides)
    return row


def build_gold(database: Path, trips: list[dict[str, Any]]) -> None:
    """Write fct_trips with these trips, and the two lookup tables."""
    columns = ", ".join(f"{name} {kind}" for name, kind in FCT_TRIPS_COLUMNS.items())
    connection = duckdb.connect(str(database))
    try:
        connection.execute(f"create table fct_trips ({columns})")
        for row_id, row in enumerate(trips):
            values = {"source_month": f"{row['pickup_date']:%Y-%m}", "source_row_id": row_id}
            values.update(row)
            connection.execute(INSERT_TRIP, [values[name] for name in FCT_TRIPS_COLUMNS])
        connection.execute(
            "create table dim_zone (location_id integer, borough varchar,"
            " zone varchar, is_unknown_zone boolean)"
        )
        for zone in ZONES:
            connection.execute("insert into dim_zone values (?, ?, ?, ?)", list(zone))
        connection.execute(
            "create table dim_payment_type (payment_type integer, payment_type_name varchar)"
        )
        for payment_type in PAYMENT_TYPES:
            connection.execute("insert into dim_payment_type values (?, ?)", list(payment_type))
    finally:
        connection.close()


def build_pipeline_status(
    database: Path,
    months: list[tuple[str, int, int]],
    rule_counts: list[tuple[str, str, int]],
) -> None:
    """Write the three pipeline status tables.

    months holds (source_month, input_rows, rejected_rows); accepted is the
    difference. rule_counts holds (source_month, rule, rejected_rows).
    gold_build gets one row built at 9 Dec 2026 14:05 UTC.
    """
    connection = duckdb.connect(str(database))
    try:
        connection.execute(
            "create table pipeline_months (source_month varchar, processed_at timestamptz,"
            " input_rows bigint, accepted_rows bigint, rejected_rows bigint)"
        )
        for month, input_rows, rejected_rows in months:
            connection.execute(
                "insert into pipeline_months values"
                " (?, timestamptz '2026-12-09 13:00:00+00', ?, ?, ?)",
                [month, input_rows, input_rows - rejected_rows, rejected_rows],
            )
        connection.execute(
            "create table pipeline_rule_counts"
            " (source_month varchar, rule varchar, rejected_rows bigint)"
        )
        for rule_count in rule_counts:
            connection.execute(
                "insert into pipeline_rule_counts values (?, ?, ?)", list(rule_count)
            )
        connection.execute(
            """
            create table gold_build as
            select timestamptz '2026-12-09 14:05:00+00' as built_at,
                   (select string_agg(source_month, ', ' order by source_month)
                    from pipeline_months) as source_months,
                   count(*) as trips,
                   min(pickup_date) as first_pickup_date,
                   max(pickup_date) as last_pickup_date
            from fct_trips
            """
        )
    finally:
        connection.close()

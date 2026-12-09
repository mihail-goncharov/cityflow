"""A small Gold DuckDB file for the dashboard tests, built without dbt.

It has only the tables and columns the dashboard reads so far, with the same
names and types as the dbt models (docs/gold.md).
"""

from datetime import date
from pathlib import Path

import duckdb

# Zones 56 and 57 share the name "Corona" in the TLC lookup.
ZONES = [
    (56, "Queens", "Corona", False),
    (57, "Queens", "Corona", False),
    (132, "Queens", "JFK Airport", False),
    (161, "Manhattan", "Midtown Center", False),
    (264, "Unknown", "N/A", True),
]
PAYMENT_TYPES = [(1, "Credit card"), (2, "Cash"), (4, "Dispute")]


def build_gold(database: Path, pickup_dates: list[date]) -> None:
    """Write fct_trips with these pickup dates, and the two lookup tables."""
    connection = duckdb.connect(str(database))
    try:
        connection.execute("create table fct_trips (pickup_date date)")
        for pickup_date in pickup_dates:
            connection.execute("insert into fct_trips values (?)", [pickup_date])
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

"""Made-up NYC TLC Yellow Taxi trips in the Raw file format, for tests."""

from datetime import datetime, timedelta
from io import BytesIO
from typing import Any

import polars as pl

from cityflow.transform.silver import MONEY_COLUMNS

# The columns and types of a TLC Yellow Taxi Parquet file.
SCHEMA: dict[str, Any] = {
    "VendorID": pl.Int32,
    "tpep_pickup_datetime": pl.Datetime("us"),
    "tpep_dropoff_datetime": pl.Datetime("us"),
    "passenger_count": pl.Int64,
    "trip_distance": pl.Float64,
    "RatecodeID": pl.Int64,
    "store_and_fwd_flag": pl.String,
    "PULocationID": pl.Int32,
    "DOLocationID": pl.Int32,
    "payment_type": pl.Int64,
    **dict.fromkeys(MONEY_COLUMNS, pl.Float64),
}


def trip(**overrides: Any) -> dict[str, Any]:
    """One valid January 2025 trip; keyword arguments replace its values."""
    row: dict[str, Any] = {
        "VendorID": 1,
        "tpep_pickup_datetime": datetime(2025, 1, 15, 10, 0),
        "tpep_dropoff_datetime": datetime(2025, 1, 15, 10, 15),
        "passenger_count": 1,
        "trip_distance": 3.2,
        "RatecodeID": 1,
        "store_and_fwd_flag": "N",
        "PULocationID": 132,
        "DOLocationID": 236,
        "payment_type": 1,
        **dict.fromkeys(MONEY_COLUMNS, 1.5),
    }
    row["fare_amount"] = 17.5
    row.update(overrides)
    return row


def raw_parquet(trips: list[dict[str, Any]]) -> bytes:
    """The trips as the bytes of a TLC Parquet file."""
    buffer = BytesIO()
    pl.DataFrame(trips, schema=SCHEMA).write_parquet(buffer)
    return buffer.getvalue()


def at(pickup: datetime) -> dict[str, datetime]:
    """Pickup and dropoff of a 15-minute trip that starts at pickup.

    Use as trip(**at(datetime(2025, 1, 31, 23, 59, 59))).
    """
    return {
        "tpep_pickup_datetime": pickup,
        "tpep_dropoff_datetime": pickup + timedelta(minutes=15),
    }


# The two months the pipeline tests run, as the files the fake TLC server
# serves. Each month has ordinary trips, trips the quality rules reject, and
# trips on the boundary between the months.
TRIPS_BY_MONTH: dict[str, list[dict[str, Any]]] = {
    # 3 trips reach Silver, 2 are rejected.
    "2025-01": [
        trip(),
        # Identical to the first: two trips, never merged into one row.
        trip(),
        # The last second of January; it ends in February but belongs to January.
        trip(**at(datetime(2025, 1, 31, 23, 59, 59))),
        # A February trip in the January file: rejected as pickup_outside_month,
        # so it is not counted in January and again in February.
        trip(**at(datetime(2025, 2, 1, 0, 0, 0))),
        trip(fare_amount=-1.0),
    ],
    # 3 trips reach Silver, 1 is rejected.
    "2025-02": [
        # The first second of February.
        trip(**at(datetime(2025, 2, 1, 0, 0, 0))),
        trip(**at(datetime(2025, 2, 14, 18, 30))),
        trip(**at(datetime(2025, 2, 14, 18, 30)), PULocationID=161, fare_amount=42.0),
        trip(**at(datetime(2025, 2, 20, 8, 0)), trip_distance=0.0),
    ],
}

"""Reruns and backfills of the whole pipeline (docs/orchestration.md, section 9).

Each test runs the real assets on small made-up months through the `pipeline`
fixture (tests/integration/conftest.py): fake TLC server, moto S3, real dbt.
"""

from datetime import datetime

import polars as pl
from dagster import AssetKey, Definitions

from cityflow.ingestion.manifest import build_manifest_key, read_manifest
from cityflow.transform.layer_manifest import read_layer_manifest
from cityflow.transform.layers import build_layer_manifest_key
from cityflow.transform.reasons import RejectReason
from cityflow.transform.split import REJECT_REASONS_COLUMN
from orchestration import assets
from orchestration.assets import gold_marts, medallion_layers, raw_trips
from orchestration.automation import monthly_pipeline
from orchestration.gold import published_silver_months
from tests.integration.conftest import MART_KEYS
from tests.taxi_data import TRIPS_BY_MONTH, at, trip

LAYERS = ("bronze", "silver", "quarantine")


def test_the_month_reaches_every_stage(pipeline):
    pipeline.serve("2025-02", TRIPS_BY_MONTH["2025-02"])

    assert pipeline.run_month("2025-02").success
    assert pipeline.run_gold().success

    # Every object of every layer is in the February folders, and only there.
    keys = pipeline.adapter.list_objects()
    for layer in ("raw", *LAYERS):
        layer_keys = [key for key in keys if key.startswith(f"{layer}/")]
        assert layer_keys, f"nothing in {layer}"
        assert all("/year=2025/month=02/" in key for key in layer_keys)

    # Every manifest names the month.
    raw_keys = [key for key in keys if key.startswith("raw/") and key.endswith(".parquet")]
    raw_manifest = read_manifest(pipeline.adapter, build_manifest_key(raw_keys[0]))
    assert raw_manifest is not None
    assert raw_manifest.source_month == "2025-02"
    for layer in LAYERS:
        manifest = read_layer_manifest(
            pipeline.adapter, build_layer_manifest_key(layer, "2025-02")
        )
        assert manifest is not None
        assert manifest.source_month == "2025-02"

    # Gold was built from February only.
    assert pipeline.query("select distinct source_month from mart_daily_trips") == [
        ("2025-02",)
    ]


def run_months(pipeline, *months):
    """Serve and run each month, then build Gold once, as a backfill does."""
    for month in months:
        pipeline.serve(month, TRIPS_BY_MONTH[month])
        assert pipeline.run_month(month).success
    assert pipeline.run_gold().success


def trips_per_month(pipeline):
    rows = pipeline.query(
        "select source_month, sum(trip_count) from mart_daily_trips group by all order by all"
    )
    return dict(rows)


def test_a_trip_belongs_to_the_month_of_its_pickup(pipeline):
    run_months(pipeline, "2025-01", "2025-02")

    # The last second of January stays in January, though the trip ends in February.
    january = pipeline.layer("silver", "2025-01")
    assert datetime(2025, 1, 31, 23, 59, 59) in january["tpep_pickup_datetime"].to_list()

    # A February pickup in the January file is rejected there...
    rejected = pipeline.layer("quarantine", "2025-01").filter(
        pl.col(REJECT_REASONS_COLUMN).list.contains(RejectReason.PICKUP_OUTSIDE_MONTH)
    )
    assert rejected["tpep_pickup_datetime"].to_list() == [datetime(2025, 2, 1)]

    # ...so 1 February is counted once, from the February file.
    assert pipeline.query(
        "select source_month, trip_count from mart_daily_trips"
        " where pickup_date in ('2025-01-31', '2025-02-01') order by pickup_date"
    ) == [("2025-01", 1), ("2025-02", 1)]


def test_running_a_month_again_changes_nothing(pipeline):
    run_months(pipeline, "2025-01")
    layers = {layer: pipeline.layer(layer, "2025-01") for layer in LAYERS}
    marts = pipeline.marts()

    rerun = pipeline.run_month("2025-01")
    assert pipeline.run_gold().success

    # The published Raw file is reused, not replaced.
    [raw] = [
        event
        for event in rerun.get_asset_materialization_events()
        if event.asset_key == AssetKey("raw_trips")
    ]
    assert raw.materialization.metadata["outcome"].value == "skipped"
    # Same rows, same keys and same totals in every layer and every mart.
    for layer, rows in layers.items():
        assert pipeline.layer(layer, "2025-01").equals(rows), layer
    assert pipeline.marts() == marts
    assert pipeline.duplicate_mart_keys() == dict.fromkeys(MART_KEYS, 0)


def test_a_failed_gold_build_keeps_the_marts_and_a_retry_completes_them(
    pipeline, monkeypatch
):
    run_months(pipeline, "2025-01")
    marts_before = pipeline.marts()
    pipeline.serve("2025-02", TRIPS_BY_MONTH["2025-02"])
    assert pipeline.run_month("2025-02").success

    # Gold fails once: dbt is asked for a month that has no Silver file.
    def with_a_missing_month(storage):
        return [*published_silver_months(storage), "2025-03"]

    monkeypatch.setattr(assets, "published_silver_months", with_a_missing_month)
    failed = pipeline.run_gold(raise_on_error=False)

    assert not failed.success
    [failure] = failed.get_step_failure_events()
    assert failure.step_failure_data.user_failure_data.metadata["stage"].value == "dbt"
    # The marts still hold the last good build, not a half-built one.
    assert pipeline.marts() == marts_before

    # Retry: the same Gold build, now with the months that really exist.
    monkeypatch.setattr(assets, "published_silver_months", published_silver_months)
    assert pipeline.run_gold().success

    assert trips_per_month(pipeline) == {"2025-01": 3, "2025-02": 3}
    assert pipeline.duplicate_mart_keys() == dict.fromkeys(MART_KEYS, 0)


MARCH_TRIPS = [
    trip(**at(datetime(2025, 3, 5, 12, 0))),
    trip(**at(datetime(2025, 3, 6, 12, 0)), fare_amount=-1.0),
]
GOLD_WITHOUT_SILVER = [
    AssetKey("taxi_zone_lookup"),
    AssetKey("dim_zone"),
    AssetKey("payment_type_lookup"),
    AssetKey("dim_payment_type"),
]


def test_a_two_month_backfill_leaves_other_months_unchanged(pipeline):
    # March is already published before the backfill.
    pipeline.serve("2025-03", MARCH_TRIPS)
    assert pipeline.run_month("2025-03").success
    assert pipeline.run_gold().success
    march_before = pipeline.objects("2025-03")

    # The backfill of January and February, in the order Dagster ran it on
    # 2026-12-07: Gold without Silver first, one run per month, then the rest
    # of Gold once (docs/orchestration.md, section 8, "Gold in parts").
    assert pipeline.run_gold(selection=GOLD_WITHOUT_SILVER).success
    for month in ("2025-01", "2025-02"):
        pipeline.serve(month, TRIPS_BY_MONTH[month])
        assert pipeline.run_month(month).success
    rest_of_gold = [key for key in gold_marts.keys if key not in GOLD_WITHOUT_SILVER]
    assert pipeline.run_gold(selection=rest_of_gold).success

    # March's objects are byte for byte what they were.
    assert pipeline.objects("2025-03") == march_before
    # Both new months are complete and kept apart, and Gold has all three.
    assert pipeline.layer("silver", "2025-01").height == 3
    assert pipeline.layer("silver", "2025-02").height == 3
    assert trips_per_month(pipeline) == {"2025-01": 3, "2025-02": 3, "2025-03": 1}
    assert pipeline.duplicate_mart_keys() == dict.fromkeys(MART_KEYS, 0)


def test_the_monthly_job_runs_one_month_from_raw_to_gold(pipeline):
    """The job the weekly schedule launches: Raw to Gold in one run."""
    pipeline.serve("2025-02", TRIPS_BY_MONTH["2025-02"])
    job = Definitions(
        assets=[raw_trips, medallion_layers, gold_marts],
        jobs=[monthly_pipeline],
        resources=pipeline.resources,
    ).resolve_job_def("monthly_pipeline")

    result = job.execute_in_process(partition_key="2025-02-01")

    assert result.success
    assert pipeline.layer("silver", "2025-02").height == 3
    assert trips_per_month(pipeline) == {"2025-02": 3}

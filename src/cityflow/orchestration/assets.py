"""Dagster assets: each one wraps a CityFlow pipeline stage for one month."""

import tempfile
from collections.abc import Iterator
from pathlib import Path

import httpx
from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    MaterializeResult,
    asset,
    multi_asset,
)

from cityflow.ingestion.pipeline import ingest_month
from cityflow.orchestration.partitions import (
    month_from_partition_key,
    monthly_partitions,
)
from cityflow.orchestration.resources import S3StorageResource
from cityflow.transform.pipeline import transform_month

# Layer / dataset, the same names as the dbt source silver.yellow_trips
# (dbt/models/staging/_sources.yml), so Gold can depend on Silver by key.
BRONZE_KEY = AssetKey(["bronze", "yellow_trips"])
SILVER_KEY = AssetKey(["silver", "yellow_trips"])
QUARANTINE_KEY = AssetKey(["quarantine", "yellow_trips"])


@asset(partitions_def=monthly_partitions)
def raw_trips(
    context: AssetExecutionContext, storage: S3StorageResource
) -> MaterializeResult:
    """One month of TLC Yellow Taxi data, published to the Raw layer.

    Calls ingest_month exactly as the ingestion CLI does: the file is downloaded
    into a temporary folder that is removed afterwards, validated against the
    raw data contract and published with its manifest. A month that is already
    published with the same checksum is skipped, so rerunning is safe
    (docs/ingestion.md, section 7). Any error is raised as is and fails the run.
    """
    month = month_from_partition_key(context.partition_key)
    adapter = storage.get_adapter()

    with httpx.Client() as client, tempfile.TemporaryDirectory() as temp_dir:
        outcome = ingest_month(month, client, adapter, Path(temp_dir))

    context.log.info("Raw data for %s: %s", month, outcome)
    return MaterializeResult(metadata={"month": month, "outcome": outcome})


@multi_asset(
    specs=[
        AssetSpec(BRONZE_KEY, deps=[raw_trips]),
        AssetSpec(SILVER_KEY, deps=[raw_trips]),
        AssetSpec(QUARANTINE_KEY, deps=[raw_trips]),
    ],
    partitions_def=monthly_partitions,
)
def medallion_layers(
    context: AssetExecutionContext, storage: S3StorageResource
) -> Iterator[MaterializeResult]:
    """Bronze, Silver and Quarantine for one month, built from the Raw file.

    One call to transform_month builds all three layers, because Silver and
    Quarantine are the two halves of Bronze split by the quality rules: three
    separate assets would transform the month three times. The layers are
    published with Silver last, so a published Silver manifest means the whole
    month is done (docs/medallion.md). transform_month fails before uploading
    anything if input_rows != accepted_rows + rejected_rows.

    Each layer reports its own row count from the quality summary.
    """
    month = month_from_partition_key(context.partition_key)
    adapter = storage.get_adapter()

    with tempfile.TemporaryDirectory() as temp_dir:
        summary = transform_month(storage=adapter, month=month, work_dir=Path(temp_dir))

    context.log.info(
        "Layers for %s: %s input, %s accepted, %s rejected",
        month,
        summary["input_rows"],
        summary["accepted_rows"],
        summary["rejected_rows"],
    )
    yield MaterializeResult(
        asset_key=BRONZE_KEY,
        metadata={"month": month, "row_count": summary["input_rows"]},
    )
    yield MaterializeResult(
        asset_key=SILVER_KEY,
        metadata={"month": month, "row_count": summary["accepted_rows"]},
    )
    yield MaterializeResult(
        asset_key=QUARANTINE_KEY,
        metadata={"month": month, "row_count": summary["rejected_rows"]},
    )

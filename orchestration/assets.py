"""Dagster assets: each one wraps a CityFlow pipeline stage for one month."""

import tempfile
from pathlib import Path

import httpx
from dagster import AssetExecutionContext, MaterializeResult, asset

from cityflow.ingestion.pipeline import ingest_month
from orchestration.partitions import month_from_partition_key, monthly_partitions
from orchestration.resources import S3StorageResource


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

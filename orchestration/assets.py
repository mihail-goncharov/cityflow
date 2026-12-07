"""Dagster assets: each one wraps a CityFlow pipeline stage."""

import json
import os
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    Failure,
    MaterializeResult,
    Output,
    asset,
    multi_asset,
)
from dagster_dbt import DbtCliResource, dbt_assets
from dagster_dbt.errors import DagsterDbtCliRuntimeError

from cityflow.ingestion.pipeline import ingest_month
from cityflow.transform.pipeline import transform_month
from orchestration.dbt_project import DBT_PROJECT_DIR, dbt_project
from orchestration.gold import MARTS, count_rows, published_silver_months
from orchestration.partitions import month_from_partition_key, monthly_partitions
from orchestration.resources import S3StorageResource
from orchestration.run_metadata import (
    CONFIG_STAGES,
    GOLD_STAGES,
    INGESTION_STAGES,
    TRANSFORM_STAGES,
    failed_stage,
    tag_run_with_month,
)

# Layer / dataset, the same names as the dbt source silver.yellow_trips
# (dbt/models/staging/_sources.yml), so Gold can depend on Silver by key.
BRONZE_KEY = AssetKey(["bronze", "yellow_trips"])
SILVER_KEY = AssetKey(["silver", "yellow_trips"])
QUARANTINE_KEY = AssetKey(["quarantine", "yellow_trips"])

# The DuckDB file the Gold marts are built into, the same file a manual
# `dbt build` from the repository root uses (docs/gold.md, section 2).
DEFAULT_DUCKDB_PATH = DBT_PROJECT_DIR / "cityflow.duckdb"


@asset(partitions_def=monthly_partitions)
def raw_trips(
    context: AssetExecutionContext, storage: S3StorageResource
) -> MaterializeResult:
    """One month of TLC Yellow Taxi data, published to the Raw layer.

    Calls ingest_month exactly as the ingestion CLI does: the file is downloaded
    into a temporary folder that is removed afterwards, validated against the
    raw data contract and published with its manifest. A month that is already
    published with the same checksum is skipped, so rerunning is safe
    (docs/ingestion.md, section 7). An error fails the run with the stage it
    happened in: config, download, validate or publish, as in the CLI.
    """
    month = month_from_partition_key(context.partition_key)
    tag_run_with_month(context, month)
    with failed_stage(CONFIG_STAGES, month):
        adapter = storage.get_adapter()

    with (
        failed_stage(INGESTION_STAGES, month),
        httpx.Client() as client,
        tempfile.TemporaryDirectory() as temp_dir,
    ):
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

    Each layer reports its own row count from the quality summary. An error
    fails the run with the stage it happened in: config, input, transform,
    publish or storage, as in the CLI.
    """
    month = month_from_partition_key(context.partition_key)
    tag_run_with_month(context, month)
    with failed_stage(CONFIG_STAGES, month):
        adapter = storage.get_adapter()

    with failed_stage(TRANSFORM_STAGES, month), tempfile.TemporaryDirectory() as temp_dir:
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


@dbt_assets(manifest=dbt_project.manifest_path, project=dbt_project)
def gold_marts(
    context: AssetExecutionContext, dbt: DbtCliResource, storage: S3StorageResource
) -> Iterator[Any]:
    """The Gold marts, rebuilt by dbt from every month with published Silver.

    Gold is not partitioned: every mart is a table replaced on each build from
    all months in source_months (docs/gold.md, section 6). So the build reads
    every month whose Silver manifest is published, which makes it
    deterministic, and leaves out a month that is still pending
    (docs/orchestration.md, section 4). dbt's tests run in the same build and
    show up in Dagster as asset checks.

    Each model records the months it was built from and its row count. An
    error fails the run with its stage: config, storage (listing Silver),
    input (no published month) or dbt (a model or a test failed).
    """
    with failed_stage(CONFIG_STAGES):
        adapter = storage.get_adapter()
    with failed_stage(GOLD_STAGES):
        months = published_silver_months(adapter)
    if not months:
        raise Failure(
            "No month has published Silver yet; materialize medallion_layers first",
            metadata={"stage": "input"},
        )

    # Each Dagster run is its own process, so these settings reach only this
    # run's dbt (docs/orchestration.md, section 11).
    os.environ["CITYFLOW_SILVER_ROOT"] = storage.silver_root()
    # Absolute path: dbt runs from inside dbt/, so the relative default breaks.
    os.environ.setdefault("CITYFLOW_DUCKDB_PATH", str(DEFAULT_DUCKDB_PATH))
    # Run only the dbt tests whose models this run builds (section 8, "Gold in parts").
    os.environ["DBT_INDIRECT_SELECTION"] = "buildable"
    context.log.info(
        "Building Gold from Silver months %s into %s",
        ", ".join(months),
        os.environ["CITYFLOW_DUCKDB_PATH"],
    )

    build = dbt.cli(
        ["build", "--vars", json.dumps({"source_months": months})],
        context=context,
    )
    # The marts' row counts can only be read once dbt has exited and released
    # the DuckDB file, so their outputs are held back until then. Every other
    # event is passed on as dbt reports it.
    held_marts: list[Output[Any]] = []
    with failed_stage(GOLD_STAGES):
        try:
            for event in build.stream():
                if isinstance(event, Output):
                    event = event.with_metadata(
                        {**event.metadata, "source_months": ", ".join(months)}
                    )
                    if event.output_name in MARTS:
                        held_marts.append(event)
                        continue
                yield event
        except DagsterDbtCliRuntimeError:
            # A mart that was built is still reported, only without its count.
            yield from held_marts
            raise

        # Count only the marts this run built: a run of part of Gold may build
        # none, and on a new DuckDB file the others do not exist yet.
        built_marts = [event.output_name for event in held_marts]
        row_counts = (
            count_rows(Path(os.environ["CITYFLOW_DUCKDB_PATH"]), built_marts)
            if built_marts
            else {}
        )
        for event in held_marts:
            yield event.with_metadata(
                {**event.metadata, "dagster/row_count": row_counts[event.output_name]}
            )

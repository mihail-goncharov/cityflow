"""Gold: which months the dbt build reads and what it built (docs/orchestration.md)."""

from collections.abc import Iterable
from pathlib import Path

import duckdb

from cityflow.storage.s3_adapter import S3StorageAdapter
from cityflow.transform.layer_manifest import read_layer_manifest
from cityflow.transform.layers import DATASET_PATH

# Every month's Silver folder starts with this prefix:
# silver/nyc_tlc/yellow_taxi/year=<YYYY>/month=<MM>/
SILVER_PREFIX = f"silver/{DATASET_PATH}/"
MANIFEST_FILENAME = "manifest.json"

# The Gold tables whose row counts each build records (docs/gold.md): the three
# marts, the trip fact table and the pipeline status tables the dashboard
# queries. gold_marts holds their outputs back until dbt has finished, in build
# order, so gold_build, which depends on all of them, must be listed too.
MARTS = (
    "mart_daily_trips",
    "mart_hourly_demand",
    "mart_pickup_zone_daily",
    "fct_trips",
    "pipeline_months",
    "pipeline_rule_counts",
    "gold_build",
)


def published_silver_months(storage: S3StorageAdapter) -> list[str]:
    """Return the months whose Silver is published, sorted, as YYYY-MM.

    The Gold marts are rebuilt from every month in this list, so Gold always
    matches the finished Silver months. A month whose Silver manifest is still
    ``pending`` (an interrupted or running transform) is left out instead of
    being read half-done. The month is taken from the manifest's
    ``source_month``, not parsed from the object key.
    """
    manifest_keys = [
        key
        for key in storage.list_objects(SILVER_PREFIX)
        if key.endswith(MANIFEST_FILENAME)
    ]
    months = []
    for key in manifest_keys:
        manifest = read_layer_manifest(storage, key)
        if manifest is not None and manifest.publication_status == "published":
            months.append(manifest.source_month)
    return sorted(months)


def count_rows(database: Path, tables: Iterable[str]) -> dict[str, int]:
    """Return the row count of each table in the DuckDB file, by table name.

    The file is opened read-only, after the dbt build has finished with it:
    DuckDB allows one writer per file (docs/orchestration.md, section 7).
    """
    connection = duckdb.connect(str(database), read_only=True)
    try:
        return {
            # The table names are the fixed names in MARTS, not user input.
            table: connection.execute(f"select count(*) from {table}").fetchone()[0]  # type: ignore[index]  # noqa: S608
            for table in tables
        }
    finally:
        connection.close()

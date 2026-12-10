"""A whole CityFlow pipeline in one test process (docs/orchestration.md, section 9).

The real assets run with Dagster's materialize(): a fake TLC server serves
small made-up Parquet files, moto's in-memory S3 replaces RustFS, and dbt
builds Gold with the dev target into a temporary DuckDB file. Silver is copied
from moto to a local folder when Gold asks for it, because DuckDB, which dbt
uses to read Silver, cannot see moto's in-memory S3.
"""

from collections.abc import Iterator
from dataclasses import dataclass, field
from io import BytesIO
from pathlib import Path
from typing import Any

import boto3
import duckdb
import httpx
import polars as pl
import pytest
from dagster import ExecuteInProcessResult, materialize
from dagster_dbt import DbtCliResource
from moto import mock_aws

from cityflow.ingestion.download import build_source_url
from cityflow.storage.s3_adapter import S3StorageAdapter
from cityflow.transform.layers import Layer, build_layer_key
from orchestration.assets import gold_marts, medallion_layers, raw_trips
from orchestration.dbt_project import dbt_project
from orchestration.gold import SILVER_PREFIX
from orchestration.resources import S3StorageResource
from tests.taxi_data import raw_parquet

PIPELINE_BUCKET = "cityflow-pipeline-test"

# The grain of every mart: the columns that must be unique (docs/gold.md).
MART_KEYS = {
    "mart_daily_trips": ["pickup_date"],
    "mart_hourly_demand": ["pickup_date", "pickup_hour"],
    "mart_pickup_zone_daily": ["pickup_date", "pickup_location_id"],
    "fct_trips": ["source_month", "source_row_id"],
}


class MotoStorage(S3StorageResource):
    """The bucket in moto's in-memory S3, with Silver copied out for dbt."""

    local_silver_root: str

    def get_adapter(self) -> S3StorageAdapter:
        # Every client created inside mock_aws() sees the same in-memory S3.
        return S3StorageAdapter(self.bucket, boto3.client("s3", region_name="us-east-1"))

    def silver_root(self) -> str:
        """Copy every Silver object to the local folder and return it.

        The folder gets the same year=<YYYY>/month=<MM>/ layout as the bucket,
        which is what Gold reads: the Parquet file through the dbt source
        (dbt/models/staging/_sources.yml), and manifest.json and
        quality_summary.json through the staging models that read them with
        read_json (docs/gold.md, section 1).
        """
        adapter = self.get_adapter()
        root = Path(self.local_silver_root)
        for key in adapter.list_objects(SILVER_PREFIX):
            target = root / key.removeprefix(SILVER_PREFIX)
            target.parent.mkdir(parents=True, exist_ok=True)
            adapter.download_object(key, target)
        return str(root)


@dataclass
class Pipeline:
    """Runs the assets as Dagster would, and reads what they produced."""

    adapter: S3StorageAdapter
    database: Path
    resources: dict[str, Any]
    # Month (YYYY-MM) -> bytes of the Parquet file the fake TLC server serves.
    tlc_files: dict[str, bytes] = field(default_factory=dict)

    def serve(self, month: str, trips: list[dict[str, Any]]) -> None:
        """Let the fake TLC server serve these trips as the month's file."""
        self.tlc_files[month] = raw_parquet(trips)

    def run_month(self, month: str, **kwargs: Any) -> ExecuteInProcessResult:
        """Raw, Bronze, Silver and Quarantine for one month, as one partition."""
        return materialize(
            [raw_trips, medallion_layers],
            partition_key=f"{month}-01",
            resources=self.resources,
            **kwargs,
        )

    def run_gold(self, **kwargs: Any) -> ExecuteInProcessResult:
        """The whole Gold build, from every month with published Silver."""
        return materialize([gold_marts], resources=self.resources, **kwargs)

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        """Run a read-only query on the Gold DuckDB file."""
        connection = duckdb.connect(str(self.database), read_only=True)
        try:
            return connection.execute(sql).fetchall()
        finally:
            connection.close()

    def layer(self, layer: Layer, month: str) -> pl.DataFrame:
        """The published rows of one layer for one month."""
        data = self.adapter.read_bytes(build_layer_key(layer, month))
        assert data is not None, f"no {layer} for {month}"
        return pl.read_parquet(BytesIO(data))

    def objects(self, month: str) -> dict[str, bytes]:
        """Every stored object of the month, in every layer, by key."""
        year, month_number = month.split("-")
        folder = f"/year={year}/month={month_number}/"
        return {
            key: self.adapter.read_bytes(key) or b""
            for key in self.adapter.list_objects()
            if folder in key
        }

    def marts(self) -> dict[str, list[tuple[Any, ...]]]:
        """Every row of every mart, sorted, so equal data compares equal."""
        return {
            mart: self.query(f"select * from {mart} order by all")  # noqa: S608
            for mart in MART_KEYS
        }

    def duplicate_mart_keys(self) -> dict[str, int]:
        """Rows beyond the first for each key, per mart; 0 means unique."""
        return {
            mart: self.query(
                f"select count(*) - count(distinct ({', '.join(keys)})) from {mart}"  # noqa: S608
            )[0][0]
            for mart, keys in MART_KEYS.items()
        }


@pytest.fixture
def pipeline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Pipeline]:
    """An empty bucket, an empty Gold database and a fake TLC server."""
    database = tmp_path / "gold.duckdb"
    monkeypatch.setenv("CITYFLOW_DUCKDB_PATH", str(database))
    # gold_marts sets these; deleting them first makes pytest restore them.
    monkeypatch.delenv("CITYFLOW_SILVER_ROOT", raising=False)
    monkeypatch.delenv("DBT_INDIRECT_SELECTION", raising=False)

    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=PIPELINE_BUCKET)
        pipeline = Pipeline(
            adapter=S3StorageAdapter(PIPELINE_BUCKET, client),
            database=database,
            resources={
                "storage": MotoStorage(
                    bucket=PIPELINE_BUCKET, local_silver_root=str(tmp_path / "silver")
                ),
                "dbt": DbtCliResource(project_dir=dbt_project, target="dev"),
            },
        )

        def fake_tlc(request: httpx.Request) -> httpx.Response:
            for month, content in pipeline.tlc_files.items():
                if str(request.url) == build_source_url(month):
                    # Streamed, as from a real server, so the download's size
                    # check counts the bytes (see tests/unit/test_download.py).
                    return httpx.Response(
                        200,
                        content=iter([content]),
                        headers={"Content-Length": str(len(content))},
                    )
            # What TLC's CloudFront answers for a file that is not published.
            return httpx.Response(403)

        # raw_trips opens its own httpx.Client; give it one that talks to the
        # fake server instead of the network.
        real_client = httpx.Client
        monkeypatch.setattr(
            httpx, "Client", lambda: real_client(transport=httpx.MockTransport(fake_tlc))
        )
        yield pipeline

from datetime import datetime
from pathlib import Path

import boto3
import polars as pl
import pytest
from dbt.cli.main import dbtRunner
from moto import mock_aws

from cityflow.ingestion.validate import REQUIRED_COLUMNS
from cityflow.storage.s3_adapter import S3StorageAdapter

BUCKET = "test-bucket"
DBT_PROJECT_DIR = Path(__file__).resolve().parents[1] / "dbt"


def pytest_sessionstart(session: pytest.Session) -> None:
    """Parse the dbt project once, before any test module is imported.

    orchestration.definitions reads dbt/target/manifest.json when it is
    imported, and dbt/target/ is not in Git, so CI has no manifest until this
    runs. Parsing reads no data and needs no credentials.
    """
    project_dir = str(DBT_PROJECT_DIR)
    result = dbtRunner().invoke(
        ["parse", "--project-dir", project_dir, "--profiles-dir", project_dir, "--quiet"]
    )
    if not result.success:
        raise pytest.UsageError(f"dbt parse failed: {result.exception}")


@pytest.fixture()
def valid_trips() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "tpep_pickup_datetime": [datetime(2025, 1, 1, 10, 0)],
            "tpep_dropoff_datetime": [datetime(2025, 1, 1, 10, 15)],
            "PULocationID": [132],
            "DOLocationID": [236],
            "trip_distance": [3.2],
            "fare_amount": [17.5],
            "total_amount": [24.8],
        },
        schema=REQUIRED_COLUMNS,
    )


@pytest.fixture
def adapter():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=BUCKET)
        yield S3StorageAdapter(BUCKET, client)


@pytest.fixture()
def tmp_file(tmp_path) -> Path:
    return tmp_path / "file.parquet"

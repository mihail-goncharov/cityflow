from pathlib import Path

import pytest
from dagster import materialize

from orchestration import assets
from orchestration.assets import raw_trips
from orchestration.resources import S3StorageResource


@pytest.fixture
def storage(monkeypatch) -> S3StorageResource:
    # Creating a boto3 client makes no network call, so dummy values are enough.
    monkeypatch.setenv("S3_ENDPOINT_URL", "http://127.0.0.1:9000")
    monkeypatch.setenv("S3_ACCESS_KEY", "test-access-key")
    monkeypatch.setenv("S3_SECRET_KEY", "test-secret-key")
    return S3StorageResource(bucket="cityflow-test")


@pytest.fixture
def ingest_calls(monkeypatch) -> list[dict]:
    """Replace ingest_month, which has its own tests, and record each call."""
    calls: list[dict] = []

    def fake_ingest_month(month, client, storage, workdir):
        calls.append(
            {"month": month, "bucket": storage.bucket, "workdir": Path(workdir)}
        )
        assert Path(workdir).is_dir()
        return "published"

    monkeypatch.setattr(assets, "ingest_month", fake_ingest_month)
    return calls


def test_raw_trips_ingests_the_month_of_its_partition(storage, ingest_calls):
    result = materialize(
        [raw_trips], partition_key="2025-02-01", resources={"storage": storage}
    )

    assert result.success
    assert len(ingest_calls) == 1
    assert ingest_calls[0]["month"] == "2025-02"
    assert ingest_calls[0]["bucket"] == "cityflow-test"


def test_raw_trips_removes_its_work_folder(storage, ingest_calls):
    materialize([raw_trips], partition_key="2025-01-01", resources={"storage": storage})

    assert not ingest_calls[0]["workdir"].exists()


def test_raw_trips_records_the_outcome(storage, ingest_calls):
    result = materialize(
        [raw_trips], partition_key="2025-01-01", resources={"storage": storage}
    )

    materialization = result.asset_materializations_for_node("raw_trips")[0]
    assert materialization.metadata["month"].value == "2025-01"
    assert materialization.metadata["outcome"].value == "published"


def test_raw_trips_fails_the_run_when_ingestion_fails(storage, monkeypatch):
    def failing_ingest_month(month, client, storage, workdir):
        raise RuntimeError("download failed")

    monkeypatch.setattr(assets, "ingest_month", failing_ingest_month)

    result = materialize(
        [raw_trips],
        partition_key="2025-01-01",
        resources={"storage": storage},
        raise_on_error=False,
    )

    assert not result.success

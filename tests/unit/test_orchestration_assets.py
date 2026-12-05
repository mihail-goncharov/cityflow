from pathlib import Path

import pytest
from dagster import DagsterInstance, materialize

from orchestration import assets
from orchestration.assets import (
    BRONZE_KEY,
    QUARANTINE_KEY,
    SILVER_KEY,
    medallion_layers,
    raw_trips,
)
from orchestration.resources import S3StorageResource
from orchestration.run_metadata import MONTH_TAG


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


def test_runs_are_tagged_with_their_month(storage, ingest_calls, transform_calls):
    instance = DagsterInstance.ephemeral()

    result = materialize(
        [raw_trips, medallion_layers],
        partition_key="2025-02-01",
        resources={"storage": storage},
        instance=instance,
    )

    assert instance.get_run_by_id(result.run_id).tags[MONTH_TAG] == "2025-02"


SUMMARY = {
    "source_month": "2025-01",
    "input_rows": 10,
    "accepted_rows": 7,
    "rejected_rows": 3,
}


@pytest.fixture
def transform_calls(monkeypatch) -> list[dict]:
    """Replace transform_month, which has its own tests, and record each call."""
    calls: list[dict] = []

    def fake_transform_month(storage, month, work_dir):
        calls.append({"month": month, "bucket": storage.bucket, "work_dir": work_dir})
        assert work_dir.is_dir()
        return SUMMARY

    monkeypatch.setattr(assets, "transform_month", fake_transform_month)
    return calls


def materialize_layers(storage, partition_key="2025-01-01", **kwargs):
    return materialize(
        [medallion_layers],
        partition_key=partition_key,
        resources={"storage": storage},
        **kwargs,
    )


def test_medallion_layers_transforms_the_month_of_its_partition_once(
    storage, transform_calls
):
    result = materialize_layers(storage, partition_key="2025-03-01")

    assert result.success
    assert len(transform_calls) == 1
    assert transform_calls[0]["month"] == "2025-03"
    assert transform_calls[0]["bucket"] == "cityflow-test"


def test_medallion_layers_removes_its_work_folder(storage, transform_calls):
    materialize_layers(storage)

    assert not transform_calls[0]["work_dir"].exists()


@pytest.mark.parametrize(
    ("asset_key", "row_count"),
    [(BRONZE_KEY, 10), (SILVER_KEY, 7), (QUARANTINE_KEY, 3)],
)
def test_each_layer_reports_its_own_row_count(
    storage, transform_calls, asset_key, row_count
):
    result = materialize_layers(storage)

    materializations = {
        m.asset_key: m for m in result.asset_materializations_for_node("medallion_layers")
    }
    assert materializations[asset_key].metadata["row_count"].value == row_count
    assert materializations[asset_key].metadata["month"].value == "2025-01"


def test_medallion_layers_fails_the_run_when_the_transform_fails(storage, monkeypatch):
    def failing_transform_month(storage, month, work_dir):
        raise RuntimeError("Raw file is not published")

    monkeypatch.setattr(assets, "transform_month", failing_transform_month)

    result = materialize_layers(storage, raise_on_error=False)

    assert not result.success

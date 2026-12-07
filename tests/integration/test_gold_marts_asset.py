"""Run the gold_marts asset with real dbt and DuckDB on the Silver fixture.

The real asset reads Silver from RustFS with the rustfs target. Here the dbt
target is dev and the Silver root is the local fixture folder, so the test needs
neither RustFS nor credentials, but runs the same `dbt build` through Dagster.
"""

from pathlib import Path

import duckdb
import pytest
from dagster import AssetKey, Failure, materialize
from dagster_dbt import DbtCliResource

from cityflow.gold.fixture import FIXTURE_MONTH, silver_root, write_silver_fixture
from orchestration import assets
from orchestration.assets import gold_marts
from orchestration.dbt_project import dbt_project
from orchestration.gold import MARTS
from orchestration.resources import S3StorageResource


class LocalSilverStorage(S3StorageResource):
    """Storage whose Silver is a local folder, which DuckDB can read directly."""

    local_silver_root: str

    def silver_root(self) -> str:
        return self.local_silver_root


@pytest.fixture
def gold_env(tmp_path, monkeypatch) -> dict:
    """A Silver fixture on disk, an empty DuckDB path and dummy S3 settings."""
    fixture_dir = tmp_path / "fixture"
    write_silver_fixture(fixture_dir)
    database = tmp_path / "gold.duckdb"

    monkeypatch.setenv("CITYFLOW_DUCKDB_PATH", str(database))
    # The asset sets CITYFLOW_SILVER_ROOT; this makes pytest restore it afterwards.
    monkeypatch.delenv("CITYFLOW_SILVER_ROOT", raising=False)
    monkeypatch.delenv("DBT_INDIRECT_SELECTION", raising=False)
    # Creating a boto3 client makes no network call, so dummy values are enough.
    monkeypatch.setenv("S3_ENDPOINT_URL", "http://127.0.0.1:9000")
    monkeypatch.setenv("S3_ACCESS_KEY", "test-access-key")
    monkeypatch.setenv("S3_SECRET_KEY", "test-secret-key")

    resources = {
        "dbt": DbtCliResource(project_dir=dbt_project, target="dev"),
        "storage": LocalSilverStorage(
            bucket="cityflow-test", local_silver_root=str(silver_root(fixture_dir))
        ),
    }
    return {"database": database, "resources": resources}


def count_rows(database: Path, table: str) -> int:
    connection = duckdb.connect(str(database), read_only=True)
    try:
        return connection.execute(f"select count(*) from {table}").fetchone()[0]  # noqa: S608
    finally:
        connection.close()


def test_gold_marts_builds_the_marts_from_published_silver(gold_env, monkeypatch):
    monkeypatch.setattr(assets, "published_silver_months", lambda storage: [FIXTURE_MONTH])

    result = materialize([gold_marts], resources=gold_env["resources"])

    assert result.success
    # Rows for the fixture trips, as in tests/integration/test_gold_rebuild.py.
    assert count_rows(gold_env["database"], "mart_daily_trips") == 2
    assert count_rows(gold_env["database"], "mart_hourly_demand") == 5
    assert count_rows(gold_env["database"], "mart_pickup_zone_daily") == 5


def test_gold_marts_fails_without_published_silver(gold_env, monkeypatch):
    monkeypatch.setattr(assets, "published_silver_months", lambda storage: [])

    with pytest.raises(Failure, match="No month has published Silver yet") as failure:
        materialize([gold_marts], resources=gold_env["resources"])

    assert failure.value.metadata["stage"].value == "input"
    assert not gold_env["database"].exists()


def test_each_mart_records_its_row_count_and_source_months(gold_env, monkeypatch):
    monkeypatch.setattr(assets, "published_silver_months", lambda storage: [FIXTURE_MONTH])

    result = materialize([gold_marts], resources=gold_env["resources"])

    metadata = {
        event.asset_key.to_user_string(): event.materialization.metadata
        for event in result.get_asset_materialization_events()
    }
    for mart in MARTS:
        assert metadata[mart]["dagster/row_count"].value == count_rows(
            gold_env["database"], mart
        )
        assert metadata[mart]["source_months"].value == FIXTURE_MONTH


def test_a_run_that_builds_no_mart_works_on_an_empty_database(gold_env, monkeypatch):
    """A backfill first runs the Gold models that need no Silver on their own.

    That run builds dim_zone and the zone seed but no mart. On a new DuckDB
    file it must neither run a test that reads stg_silver_trips nor count the
    marts: none of them exist yet.
    """
    monkeypatch.setattr(assets, "published_silver_months", lambda storage: [FIXTURE_MONTH])

    result = materialize(
        [gold_marts],
        selection=[AssetKey("dim_zone"), AssetKey("taxi_zone_lookup")],
        resources=gold_env["resources"],
    )

    assert result.success
    assert count_rows(gold_env["database"], "dim_zone") > 0


def test_a_failed_dbt_build_fails_at_stage_dbt(gold_env, monkeypatch):
    # The fixture has no Silver for 2025-02, so dbt cannot read that month.
    monkeypatch.setattr(
        assets, "published_silver_months", lambda storage: [FIXTURE_MONTH, "2025-02"]
    )

    with pytest.raises(Failure) as failure:
        materialize([gold_marts], resources=gold_env["resources"])

    assert failure.value.metadata["stage"].value == "dbt"


def test_gold_marts_uses_the_default_database_when_none_is_set(
    gold_env, tmp_path, monkeypatch
):
    """Without CITYFLOW_DUCKDB_PATH, the marts go to the default file.

    The default must be absolute: dbt runs from inside dbt/, so the relative
    default in profiles.yml would point to dbt/dbt/cityflow.duckdb.
    """
    default_database = tmp_path / "default" / "cityflow.duckdb"
    default_database.parent.mkdir()
    monkeypatch.delenv("CITYFLOW_DUCKDB_PATH")
    monkeypatch.setattr(assets, "DEFAULT_DUCKDB_PATH", default_database)
    monkeypatch.setattr(assets, "published_silver_months", lambda storage: [FIXTURE_MONTH])

    result = materialize([gold_marts], resources=gold_env["resources"])

    assert result.success
    assert count_rows(default_database, "mart_daily_trips") == 2


def test_default_database_is_the_absolute_path_a_manual_build_uses():
    assert assets.DEFAULT_DUCKDB_PATH.is_absolute()
    assert assets.DEFAULT_DUCKDB_PATH == Path(__file__).resolve().parents[2] / "dbt" / "cityflow.duckdb"

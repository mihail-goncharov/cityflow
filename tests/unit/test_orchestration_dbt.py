import json

import pytest
from dagster import AssetCheckKey, AssetKey
from dagster_dbt import DagsterDbtTranslator

from orchestration.assets import SILVER_KEY, gold_marts
from orchestration.dbt_project import dbt_project


def test_dbt_silver_source_is_the_silver_asset():
    """dbt's source silver.yellow_trips and our Silver asset must share a key.

    That shared key is what connects the dbt models to the Python assets in one
    graph: Gold then depends on the Silver that medallion_layers publishes.
    """
    manifest = json.loads(dbt_project.manifest_path.read_text(encoding="utf-8"))
    source = manifest["sources"]["source.cityflow.silver.yellow_trips"]

    assert DagsterDbtTranslator().get_asset_key(source) == SILVER_KEY


@pytest.mark.parametrize(
    ("test_name", "model"),
    [
        ("int_trips_with_pickup_zone_keeps_trip_count", "int_trips_with_pickup_zone"),
        ("mart_daily_trips_reconciles_with_silver", "mart_daily_trips"),
        ("mart_hourly_demand_reconciles_with_silver", "mart_hourly_demand"),
        ("mart_pickup_zone_daily_reconciles_with_silver", "mart_pickup_zone_daily"),
    ],
)
def test_dbt_tests_that_read_two_nodes_are_checks_of_their_model(test_name, model):
    """These tests read two nodes, so dagster-dbt needs their meta to place them.

    Without it they still run, but show up as observations with a warning
    instead of checks on the model (docs/orchestration.md, section 8).
    """
    assert AssetCheckKey(AssetKey(model), test_name) in gold_marts.check_keys

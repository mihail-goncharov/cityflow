import json

from dagster_dbt import DagsterDbtTranslator

from orchestration.assets import SILVER_KEY
from orchestration.dbt_project import dbt_project


def test_dbt_silver_source_is_the_silver_asset():
    """dbt's source silver.yellow_trips and our Silver asset must share a key.

    That shared key is what connects the dbt models to the Python assets in one
    graph: Gold then depends on the Silver that medallion_layers publishes.
    """
    manifest = json.loads(dbt_project.manifest_path.read_text(encoding="utf-8"))
    source = manifest["sources"]["source.cityflow.silver.yellow_trips"]

    assert DagsterDbtTranslator().get_asset_key(source) == SILVER_KEY

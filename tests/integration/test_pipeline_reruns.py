"""Reruns and backfills of the whole pipeline (docs/orchestration.md, section 9).

Each test runs the real assets on small made-up months through the `pipeline`
fixture (tests/integration/conftest.py): fake TLC server, moto S3, real dbt.
"""

from cityflow.ingestion.manifest import build_manifest_key, read_manifest
from cityflow.transform.layer_manifest import read_layer_manifest
from cityflow.transform.layers import build_layer_manifest_key
from tests.taxi_data import TRIPS_BY_MONTH

LAYERS = ("bronze", "silver", "quarantine")


def test_the_month_reaches_every_stage(pipeline):
    pipeline.serve("2025-02", TRIPS_BY_MONTH["2025-02"])

    assert pipeline.run_month("2025-02").success
    assert pipeline.run_gold().success

    # Every object of every layer is in the February folders, and only there.
    keys = pipeline.adapter.list_objects()
    for layer in ("raw", *LAYERS):
        layer_keys = [key for key in keys if key.startswith(f"{layer}/")]
        assert layer_keys, f"nothing in {layer}"
        assert all("/year=2025/month=02/" in key for key in layer_keys)

    # Every manifest names the month.
    raw_keys = [key for key in keys if key.startswith("raw/") and key.endswith(".parquet")]
    raw_manifest = read_manifest(pipeline.adapter, build_manifest_key(raw_keys[0]))
    assert raw_manifest is not None
    assert raw_manifest.source_month == "2025-02"
    for layer in LAYERS:
        manifest = read_layer_manifest(
            pipeline.adapter, build_layer_manifest_key(layer, "2025-02")
        )
        assert manifest is not None
        assert manifest.source_month == "2025-02"

    # Gold was built from February only.
    assert pipeline.query("select distinct source_month from mart_daily_trips") == [
        ("2025-02",)
    ]

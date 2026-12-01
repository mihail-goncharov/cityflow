from cityflow.transform.layer_manifest import (
    SCHEMA_VERSION,
    LayerManifest,
    write_layer_manifest,
)
from cityflow.transform.layers import (
    build_layer_key,
    build_layer_manifest_key,
    build_quality_summary_key,
)
from orchestration.gold import published_silver_months


def publish_manifest(adapter, layer, month, status="published") -> None:
    """Write a layer manifest for a month, as transform_month would."""
    manifest = LayerManifest(
        layer=layer,
        source_month=month,
        source_object_key=f"raw/{month}.parquet",
        source_sha256="a" * 64,
        row_count=3,
        sha256="b" * 64,
        size_bytes=13,
        processed_at="2026-12-01T10:00:00+00:00",
        schema_version=SCHEMA_VERSION,
        publication_status=status,
    )
    write_layer_manifest(adapter, build_layer_manifest_key(layer, month), manifest)


def test_no_silver_means_no_months(adapter):
    assert published_silver_months(adapter) == []


def test_published_months_are_returned_sorted(adapter):
    publish_manifest(adapter, "silver", "2025-03")
    publish_manifest(adapter, "silver", "2025-01")
    publish_manifest(adapter, "silver", "2025-02")

    assert published_silver_months(adapter) == ["2025-01", "2025-02", "2025-03"]


def test_a_pending_month_is_left_out(adapter):
    publish_manifest(adapter, "silver", "2025-01")
    publish_manifest(adapter, "silver", "2025-02", status="pending")

    assert published_silver_months(adapter) == ["2025-01"]


def test_other_layers_are_ignored(adapter):
    publish_manifest(adapter, "bronze", "2025-01")
    publish_manifest(adapter, "quarantine", "2025-02")

    assert published_silver_months(adapter) == []


def test_data_files_and_the_quality_summary_are_not_read_as_manifests(adapter):
    publish_manifest(adapter, "silver", "2025-01")
    adapter.write_bytes(build_layer_key("silver", "2025-01"), b"not json")
    adapter.write_bytes(build_quality_summary_key("2025-01"), b'{"input_rows": 3}')

    assert published_silver_months(adapter) == ["2025-01"]

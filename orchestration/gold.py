"""Gold: which months the dbt build reads (docs/orchestration.md, section 4)."""

from cityflow.storage.s3_adapter import S3StorageAdapter
from cityflow.transform.layer_manifest import read_layer_manifest
from cityflow.transform.layers import DATASET_PATH

# Every month's Silver folder starts with this prefix:
# silver/nyc_tlc/yellow_taxi/year=<YYYY>/month=<MM>/
SILVER_PREFIX = f"silver/{DATASET_PATH}/"
MANIFEST_FILENAME = "manifest.json"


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



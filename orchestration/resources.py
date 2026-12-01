"""Dagster resources: the outside systems the CityFlow assets connect to."""

from dagster import ConfigurableResource

from cityflow.storage.s3_adapter import S3StorageAdapter, create_s3_client
from cityflow.transform.layers import DATASET_PATH


class S3StorageResource(ConfigurableResource):
    """The RustFS bucket that holds every layer, from Raw to Silver.

    Only the bucket name is Dagster config. The endpoint and the keys are read
    from the S3_* environment variables by ``create_s3_client``, the same as the
    ingestion and transform CLIs, so credentials never appear in Dagster's
    config, UI or run history.
    """

    bucket: str

    def get_adapter(self) -> S3StorageAdapter:
        """Return a storage adapter for the configured bucket."""
        return S3StorageAdapter(bucket=self.bucket, client=create_s3_client())

    def silver_root(self) -> str:
        """Return the bucket's Silver folder as the s3:// URL dbt reads.

        This is the value of CITYFLOW_SILVER_ROOT for a build from RustFS
        (docs/gold.md, section 2), derived from the bucket so the Gold build
        always reads the same bucket the pipeline published to.
        """
        return f"s3://{self.bucket}/silver/{DATASET_PATH}"

"""Dagster code location for CityFlow."""

from dagster import Definitions, EnvVar

from orchestration.assets import medallion_layers, raw_trips
from orchestration.resources import S3StorageResource

defs = Definitions(
    assets=[raw_trips, medallion_layers],
    resources={
        # The bucket name is read from S3_BUCKET when a run starts, so it is
        # not stored in the code. The keys are read by create_s3_client.
        "storage": S3StorageResource(bucket=EnvVar("S3_BUCKET")),
    },
)

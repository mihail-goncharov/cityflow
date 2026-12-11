"""Dagster code location for CityFlow."""

from dagster import Definitions, EnvVar

from cityflow.orchestration.assets import medallion_layers, raw_trips
from cityflow.orchestration.instance import check_dagster_home
from cityflow.orchestration.resources import S3StorageResource

check_dagster_home()

defs = Definitions(
    assets=[raw_trips, medallion_layers],
    resources={
        # The bucket name is read from S3_BUCKET when a run starts, so it is
        # not stored in the code. The keys are read by create_s3_client.
        "storage": S3StorageResource(bucket=EnvVar("S3_BUCKET")),
    },
)

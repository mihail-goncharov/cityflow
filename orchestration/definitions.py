"""Dagster code location for CityFlow."""

from dagster import Definitions, EnvVar
from dagster_dbt import DbtCliResource

from orchestration.assets import gold_marts, medallion_layers, raw_trips
from orchestration.automation import monthly_pipeline, weekly_new_month
from orchestration.dbt_project import dbt_project
from orchestration.resources import S3StorageResource

defs = Definitions(
    assets=[raw_trips, medallion_layers, gold_marts],
    jobs=[monthly_pipeline],
    schedules=[weekly_new_month],
    resources={
        # The bucket name is read from S3_BUCKET when a run starts, so it is
        # not stored in the code. The keys are read by create_s3_client.
        "storage": S3StorageResource(bucket=EnvVar("S3_BUCKET")),
        # Runs the dbt CLI on the project in dbt/, the same as running dbt by
        # hand. The rustfs target reads Silver from the bucket (docs/gold.md).
        "dbt": DbtCliResource(project_dir=dbt_project, target="rustfs"),
    },
)

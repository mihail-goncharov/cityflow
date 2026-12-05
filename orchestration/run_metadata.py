"""What a run records about itself: its month and the stage that failed.

The stage names are the ones the ingestion and transform CLIs already log, so a
failure reads the same in Dagster and in a terminal (docs/orchestration.md,
section 8). Credentials never appear in an error, so the reason is safe to show.
"""

from collections.abc import Iterator
from contextlib import contextmanager

import httpx
import polars as pl
from dagster import AssetExecutionContext, Failure
from dagster_dbt.errors import DagsterDbtCliRuntimeError

from cityflow.ingestion.download import DownloadError
from cityflow.ingestion.publish import PublicationError
from cityflow.ingestion.validate import ValidationError
from cityflow.storage.s3_adapter import StorageError
from cityflow.transform.pipeline import TransformInputError
from cityflow.transform.summary import CountMismatchError

# The run tag that names the month, so runs can be searched by month.
MONTH_TAG = "cityflow/month"

# Each table maps exception types to the stage they mean, checked in order.
StageTable = tuple[tuple[tuple[type[Exception], ...], str], ...]

# Building the storage adapter fails with KeyError when an S3_* variable is
# missing: the CLIs call that stage "config".
CONFIG_STAGES: StageTable = (((KeyError,), "config"),)

# The same mapping as cityflow.ingestion.__main__.
INGESTION_STAGES: StageTable = (
    ((DownloadError, httpx.HTTPError), "download"),
    ((ValidationError,), "validate"),
    ((PublicationError, StorageError), "publish"),
)

# The same mapping as cityflow.transform.__main__.
TRANSFORM_STAGES: StageTable = (
    ((TransformInputError, ValidationError), "input"),
    ((pl.exceptions.PolarsError, CountMismatchError), "transform"),
    ((PublicationError,), "publish"),
    ((StorageError,), "storage"),
)

# Gold: listing the Silver manifests, then the dbt build with its tests.
GOLD_STAGES: StageTable = (
    ((StorageError,), "storage"),
    ((DagsterDbtCliRuntimeError,), "dbt"),
)


def tag_run_with_month(context: AssetExecutionContext, month: str) -> None:
    """Add the cityflow/month tag to the current run."""
    context.instance.add_run_tags(context.run.run_id, {MONTH_TAG: month})


def stage_of(error: Exception, stages: StageTable) -> str | None:
    """Return the stage of the first entry whose types match error, else None."""
    for error_types, stage in stages:
        if isinstance(error, error_types):
            return stage
    return None


@contextmanager
def failed_stage(stages: StageTable, month: str | None = None) -> Iterator[None]:
    """Turn an error from one of the stages into a Dagster Failure naming it.

    The Failure carries the stage, the reason and, for a monthly asset, the
    month as metadata, so the run page answers "which stage failed, and why"
    without reading the traceback, which is kept as the cause. Gold is not
    monthly, so it passes no month.
    """
    try:
        yield
    except Exception as error:
        stage = stage_of(error, stages)
        if stage is None:
            # Not a known stage error, so most likely a bug: keep its own type
            # and traceback instead of passing it off as a stage failure.
            raise
        metadata = {"stage": stage, "reason": str(error)}
        if month is not None:
            metadata["month"] = month
        subject = month or "Gold"
        raise Failure(
            description=f"{subject} failed at stage {stage}: {error}",
            metadata=metadata,
        ) from error

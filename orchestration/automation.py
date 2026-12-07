"""The monthly job and the weekly schedule that runs new months.

TLC publishes each month about two months late, on no fixed date. So the
schedule runs every week, works out the next month to process, and starts a
run only when TLC has published that month's file. Otherwise it skips, with
the reason shown in the Dagster UI, instead of starting a run that would fail
at download (docs/orchestration.md, section 10).
"""

from datetime import UTC, date, datetime

import httpx
from dagster import (
    AssetSelection,
    DagsterRunStatus,
    DefaultScheduleStatus,
    RunRequest,
    RunsFilter,
    ScheduleEvaluationContext,
    SkipReason,
    define_asset_job,
    schedule,
)

from cityflow.ingestion.download import build_source_url
from orchestration.gold import published_silver_months
from orchestration.partitions import monthly_partitions
from orchestration.resources import S3StorageResource
from orchestration.run_metadata import MONTH_TAG

# Every asset, Raw to Gold, for one month per run. It takes its monthly
# partitions from the assets; Gold, which is not partitioned, runs in the same
# run after the month (docs/orchestration.md, section 4).
monthly_pipeline = define_asset_job("monthly_pipeline", selection=AssetSelection.all())

# Runs that have not finished yet: a month with one of these is not started again.
ACTIVE_STATUSES = [
    DagsterRunStatus.QUEUED,
    DagsterRunStatus.NOT_STARTED,
    DagsterRunStatus.STARTING,
    DagsterRunStatus.STARTED,
]


def next_month(done_months: list[str]) -> str:
    """Return the month after the newest done month, as YYYY-MM.

    With no done month, return the first partition's month. A month counts as
    done when its Silver is published, so a month that failed half-way is
    returned again until it is complete.
    """
    if not done_months:
        return monthly_partitions.start.strftime("%Y-%m")
    newest = date.fromisoformat(f"{max(done_months)}-01")
    following = date(newest.year + newest.month // 12, newest.month % 12 + 1, 1)
    return following.strftime("%Y-%m")


def tlc_has_published(month: str, client: httpx.Client) -> bool:
    """Return whether TLC publishes the month's file, without downloading it.

    TLC's CloudFront answers 403 (or 404) for a file that does not exist yet.
    Any other error is raised as httpx.HTTPError.
    """
    response = client.head(build_source_url(month), timeout=30)
    if response.status_code in (403, 404):
        return False
    response.raise_for_status()
    return True


@schedule(
    job=monthly_pipeline,
    cron_schedule="0 6 * * 1",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.STOPPED,
)
def weekly_new_month(
    context: ScheduleEvaluationContext, storage: S3StorageResource
) -> RunRequest | SkipReason:
    """Every Monday at 06:00 UTC, run the next month if TLC has published it.

    Off until an operator starts it in the UI. Its run goes through the queue,
    so it never runs next to another run (docs/orchestration.md, section 7).
    """
    month = next_month(published_silver_months(storage.get_adapter()))
    partition_key = f"{month}-01"

    # YYYY-MM strings sort like dates. The current month is not finished, so
    # TLC cannot have published it.
    now = context.scheduled_execution_time or datetime.now(UTC)
    if month >= now.strftime("%Y-%m"):
        return SkipReason(f"{month} has not ended yet")

    active_runs = context.instance.get_runs(
        filters=RunsFilter(
            statuses=ACTIVE_STATUSES, tags={"dagster/partition": partition_key}
        ),
        limit=1,
    )
    if active_runs:
        return SkipReason(f"A run for {month} is already queued or running")

    try:
        with httpx.Client() as client:
            published = tlc_has_published(month, client)
    except httpx.HTTPError as error:
        return SkipReason(f"Could not check TLC for {month}: {error}")
    if not published:
        return SkipReason(f"TLC has not published {month} yet")

    return RunRequest(partition_key=partition_key, tags={MONTH_TAG: month})

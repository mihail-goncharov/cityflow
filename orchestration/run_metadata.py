"""What a run records about itself (docs/orchestration.md, section 8)."""

from dagster import AssetExecutionContext

# The run tag that names the month, so runs can be searched by month.
MONTH_TAG = "cityflow/month"


def tag_run_with_month(context: AssetExecutionContext, month: str) -> None:
    """Add the cityflow/month tag to the current run."""
    context.instance.add_run_tags(context.run.run_id, {MONTH_TAG: month})

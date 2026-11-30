"""Monthly partitions: one Dagster partition is one month of TLC data."""

from dagster import MonthlyPartitionsDefinition

from cityflow.ingestion.download import parse_month

# One partition per calendar month, from January 2025, the first month of the
# project baseline. The end is open, so each new month appears when it starts.
# Dagster names a monthly partition by its first day: "2025-01-01".
monthly_partitions = MonthlyPartitionsDefinition(start_date="2025-01-01")


def month_from_partition_key(partition_key: str) -> str:
    """Return the month of a monthly partition key as YYYY-MM.

    Dagster's key "2025-01-01" becomes "2025-01", the form every pipeline stage
    and object key uses. This is the only place that conversion happens, and it
    checks the month with parse_month, the single source of truth for the month
    format. Raises ValueError for a key that is not a month.
    """
    return parse_month(partition_key.rsplit("-", 1)[0])

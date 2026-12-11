import pytest

from cityflow.orchestration.partitions import (
    month_from_partition_key,
    monthly_partitions,
)


def test_partitions_start_in_january_2025():
    assert monthly_partitions.get_first_partition_key() == "2025-01-01"


@pytest.mark.parametrize(
    ("partition_key", "month"),
    [("2025-01-01", "2025-01"), ("2025-12-01", "2025-12"), ("2026-02-01", "2026-02")],
)
def test_partition_key_becomes_the_month(partition_key, month):
    assert month_from_partition_key(partition_key) == month


@pytest.mark.parametrize("partition_key", ["2025-13-01", "not-a-month", ""])
def test_a_key_that_is_not_a_month_is_rejected(partition_key):
    with pytest.raises(ValueError, match="expected YYYY-MM"):
        month_from_partition_key(partition_key)

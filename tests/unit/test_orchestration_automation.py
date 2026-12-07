from datetime import UTC, datetime

import httpx
import pytest
from dagster import (
    DagsterRun,
    DagsterRunStatus,
    DefaultScheduleStatus,
    RunRequest,
    SkipReason,
    build_schedule_context,
    instance_for_test,
)

from orchestration import automation
from orchestration.automation import next_month, tlc_has_published, weekly_new_month
from orchestration.definitions import defs
from orchestration.resources import S3StorageResource
from orchestration.run_metadata import MONTH_TAG

# A Monday in December 2026: November 2026 is the newest finished month.
MONDAY = datetime(2026, 12, 7, 6, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    ("done_months", "expected"),
    [
        ([], "2025-01"),
        (["2025-02", "2025-01"], "2025-03"),
        (["2025-12"], "2026-01"),
    ],
)
def test_next_month_follows_the_newest_done_month(done_months, expected):
    assert next_month(done_months) == expected


@pytest.mark.parametrize(("status", "published"), [(200, True), (403, False), (404, False)])
def test_tlc_has_published_reads_the_answer_to_a_head_request(status, published):
    requests = []

    def handler(request):
        requests.append(request)
        return httpx.Response(status)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        assert tlc_has_published("2025-03", client) is published

    # Only asked whether the file exists; nothing was downloaded.
    assert [request.method for request in requests] == ["HEAD"]


def test_tlc_has_published_raises_a_server_error():
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(503)))

    with pytest.raises(httpx.HTTPStatusError):
        tlc_has_published("2025-03", client)


@pytest.fixture
def evaluate(monkeypatch):
    """Evaluate the schedule on MONDAY with January and February 2025 done."""
    monkeypatch.setenv("S3_ENDPOINT_URL", "http://127.0.0.1:9000")
    monkeypatch.setenv("S3_ACCESS_KEY", "test-access-key")
    monkeypatch.setenv("S3_SECRET_KEY", "test-secret-key")
    monkeypatch.setattr(
        automation, "published_silver_months", lambda adapter: ["2025-01", "2025-02"]
    )
    monkeypatch.setattr(automation, "tlc_has_published", lambda month, client: True)

    with instance_for_test() as instance:

        def run(when=MONDAY):
            # As a context manager, the context releases its resources afterwards.
            with build_schedule_context(
                instance=instance,
                scheduled_execution_time=when,
                resources={"storage": S3StorageResource(bucket="cityflow-test")},
            ) as context:
                return weekly_new_month(context)

        run.instance = instance
        yield run


def test_the_schedule_runs_the_next_month_when_tlc_has_it(evaluate):
    result = evaluate()

    assert isinstance(result, RunRequest)
    assert result.partition_key == "2025-03-01"
    assert result.tags[MONTH_TAG] == "2025-03"


def test_the_schedule_skips_a_month_tlc_has_not_published(evaluate, monkeypatch):
    monkeypatch.setattr(automation, "tlc_has_published", lambda month, client: False)

    result = evaluate()

    assert isinstance(result, SkipReason)
    assert result.skip_message == "TLC has not published 2025-03 yet"


def test_the_schedule_skips_when_tlc_cannot_be_reached(evaluate, monkeypatch):
    def unreachable(month, client):
        raise httpx.ConnectError("connection refused")

    monkeypatch.setattr(automation, "tlc_has_published", unreachable)

    result = evaluate()

    assert isinstance(result, SkipReason)
    assert "Could not check TLC for 2025-03" in result.skip_message


def test_the_schedule_skips_a_month_that_has_not_ended(evaluate):
    # In March 2025, March is the current month: TLC cannot have it yet.
    result = evaluate(when=datetime(2025, 3, 10, 6, 0, tzinfo=UTC))

    assert isinstance(result, SkipReason)
    assert result.skip_message == "2025-03 has not ended yet"


def test_the_schedule_does_not_start_a_month_that_is_already_running(evaluate):
    evaluate.instance.add_run(
        DagsterRun(
            job_name="monthly_pipeline",
            status=DagsterRunStatus.STARTED,
            tags={"dagster/partition": "2025-03-01"},
        )
    )

    result = evaluate()

    assert isinstance(result, SkipReason)
    assert result.skip_message == "A run for 2025-03 is already queued or running"


def test_the_schedule_is_off_until_an_operator_starts_it():
    assert weekly_new_month in defs.schedules
    assert weekly_new_month.default_status == DefaultScheduleStatus.STOPPED
    assert weekly_new_month.job_name == "monthly_pipeline"

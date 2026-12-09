import re
import subprocess
import sys

import duckdb
import pytest

from cityflow.dashboard.data import (
    GOLD_BUSY,
    GOLD_OUTDATED,
    NO_GOLD,
    GoldUnavailable,
    run_query,
)


@pytest.fixture
def gold(tmp_path):
    """A small Gold file with a few trips, built without dbt."""
    database = tmp_path / "cityflow.duckdb"
    connection = duckdb.connect(str(database))
    connection.execute("create table fct_trips (payment_type integer, fare_amount_cents bigint)")
    connection.execute("insert into fct_trips values (1, 1000), (1, 1500), (2, 700)")
    connection.close()
    return database


def test_a_query_returns_its_result(gold):
    result = run_query(
        gold,
        "select payment_type, sum(fare_amount_cents) as fare from fct_trips"
        " where payment_type = ? group by payment_type",
        [1],
    )

    assert result.to_dicts() == [{"payment_type": 1, "fare": 2500}]


def test_the_file_is_closed_after_a_query(gold):
    run_query(gold, "select 1")

    # A writer can open the file only when no reader holds it.
    duckdb.connect(str(gold)).close()


def test_a_missing_file_means_no_gold_yet(tmp_path):
    with pytest.raises(GoldUnavailable, match=re.escape(NO_GOLD)):
        run_query(tmp_path / "missing.duckdb", "select 1")


def test_a_missing_table_means_gold_is_out_of_date(gold):
    with pytest.raises(GoldUnavailable, match=re.escape(GOLD_OUTDATED)):
        run_query(gold, "select * from mart_that_does_not_exist")


def test_a_file_held_by_a_writer_means_gold_is_busy(gold):
    # Another process holds the file open for writing, as a Gold build does.
    writer = subprocess.Popen(  # noqa: S603
        [
            sys.executable,
            "-c",
            (
                "import duckdb, sys, time; c = duckdb.connect(sys.argv[1]);"
                " print('ready', flush=True); time.sleep(30)"
            ),
            str(gold),
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert writer.stdout is not None
        writer.stdout.readline()

        with pytest.raises(GoldUnavailable, match=re.escape(GOLD_BUSY)):
            run_query(gold, "select 1")
    finally:
        writer.kill()
        writer.wait()

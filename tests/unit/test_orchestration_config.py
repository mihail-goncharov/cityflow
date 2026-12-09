import importlib
import shutil

import pytest
from dagster import DagsterInstance, Definitions, QueuedRunCoordinator

from cityflow.orchestration.instance import (
    TRACKED_DAGSTER_HOME,
    DagsterHomeError,
    check_dagster_home,
)

DAGSTER_YAML = TRACKED_DAGSTER_HOME / "dagster.yaml"


def test_definitions_load(monkeypatch):
    """Dagster can load the code location, as `dagster dev` does on startup."""
    monkeypatch.setenv("DAGSTER_HOME", str(TRACKED_DAGSTER_HOME))
    definitions = importlib.import_module("cityflow.orchestration.definitions")

    Definitions.validate_loadable(definitions.defs)


def test_dagster_applies_the_one_run_limit(tmp_path):
    """Dagster itself, not only the file, must end up with a limit of 1.

    A copy of dagster.yaml in a temporary folder is loaded, so the test needs
    no DAGSTER_HOME and writes nothing into orchestration/.
    """
    shutil.copy(DAGSTER_YAML, tmp_path / "dagster.yaml")

    instance = DagsterInstance.from_config(str(tmp_path))
    try:
        coordinator = instance.run_coordinator
        assert isinstance(coordinator, QueuedRunCoordinator)
        assert coordinator.get_run_queue_config().max_concurrent_runs == 1
    finally:
        instance.dispose()


def test_check_dagster_home_accepts_the_tracked_folder():
    assert check_dagster_home({"DAGSTER_HOME": str(TRACKED_DAGSTER_HOME)}) == TRACKED_DAGSTER_HOME


def test_check_dagster_home_rejects_a_missing_variable():
    """Unset is the case where `dagster dev` would use a temporary instance."""
    with pytest.raises(DagsterHomeError, match="DAGSTER_HOME"):
        check_dagster_home({})


def test_check_dagster_home_rejects_another_folder(tmp_path):
    """A folder with its own dagster.yaml would apply different settings."""
    (tmp_path / "dagster.yaml").write_text("telemetry:\n  enabled: false\n")

    with pytest.raises(DagsterHomeError, match="DAGSTER_HOME"):
        check_dagster_home({"DAGSTER_HOME": str(tmp_path)})

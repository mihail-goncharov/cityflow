import importlib
import shutil
import sys
from pathlib import Path

import pytest
from dagster import DagsterInstance, Definitions, QueuedRunCoordinator

from cityflow.orchestration.instance import DagsterHomeError, check_dagster_home

DAGSTER_YAML = Path(__file__).resolve().parents[2] / "orchestration" / "dagster.yaml"


def import_definitions():
    """Import the code location from scratch, so the check runs every time."""
    sys.modules.pop("cityflow.orchestration.definitions", None)
    return importlib.import_module("cityflow.orchestration.definitions")


@pytest.fixture
def dagster_home(tmp_path):
    """A temporary DAGSTER_HOME with a copy of our dagster.yaml."""
    shutil.copy(DAGSTER_YAML, tmp_path / "dagster.yaml")
    return tmp_path


def test_definitions_load(monkeypatch, dagster_home):
    monkeypatch.setenv("DAGSTER_HOME", str(dagster_home))

    definitions = import_definitions()

    Definitions.validate_loadable(definitions.defs)


def test_definitions_fail_without_dagster_home(monkeypatch):
    monkeypatch.delenv("DAGSTER_HOME", raising=False)

    with pytest.raises(DagsterHomeError, match="not set"):
        import_definitions()


def test_our_dagster_yaml_passes_the_check(dagster_home):
    assert check_dagster_home({"DAGSTER_HOME": str(dagster_home)}) == dagster_home


def test_check_does_not_create_dagster_databases(dagster_home):
    check_dagster_home({"DAGSTER_HOME": str(dagster_home)})

    assert [path.name for path in dagster_home.iterdir()] == ["dagster.yaml"]


def test_dagster_itself_applies_the_one_run_limit(dagster_home):
    """The check only reads the YAML; this proves Dagster accepts the file too."""
    instance = DagsterInstance.from_config(str(dagster_home))
    try:
        coordinator = instance.run_coordinator
        assert isinstance(coordinator, QueuedRunCoordinator)
        assert coordinator.get_run_queue_config().max_concurrent_runs == 1
    finally:
        instance.dispose()


def test_relative_path_is_rejected():
    with pytest.raises(DagsterHomeError, match="absolute"):
        check_dagster_home({"DAGSTER_HOME": "orchestration"})


def test_invalid_yaml_is_rejected(tmp_path):
    (tmp_path / "dagster.yaml").write_text("run_coordinator: [")

    with pytest.raises(DagsterHomeError, match="not valid YAML"):
        check_dagster_home({"DAGSTER_HOME": str(tmp_path)})


def test_folder_without_dagster_yaml_is_rejected(tmp_path):
    with pytest.raises(DagsterHomeError, match="No dagster.yaml"):
        check_dagster_home({"DAGSTER_HOME": str(tmp_path)})


@pytest.mark.parametrize(
    "config",
    [
        # Empty file.
        "",
        # No run_coordinator section: Dagster's default limit is 10.
        "telemetry:\n  enabled: false\n",
        # Queue, but with the wrong limit.
        (
            "run_coordinator:\n"
            "  module: dagster\n"
            "  class: QueuedRunCoordinator\n"
            "  config:\n"
            "    max_concurrent_runs: 2\n"
        ),
        # Another coordinator, which has no queue.
        "run_coordinator:\n  module: dagster\n  class: DefaultRunCoordinator\n",
    ],
)
def test_config_without_one_run_limit_is_rejected(tmp_path, config):
    (tmp_path / "dagster.yaml").write_text(config)

    with pytest.raises(DagsterHomeError, match="max_concurrent_runs: 1"):
        check_dagster_home({"DAGSTER_HOME": str(tmp_path)})

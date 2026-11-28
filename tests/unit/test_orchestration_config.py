import shutil
from pathlib import Path

from dagster import DagsterInstance, Definitions
from dagster._core.run_coordinator import QueuedRunCoordinator

from orchestration.definitions import defs

DAGSTER_YAML = Path(__file__).resolve().parents[2] / "orchestration" / "dagster.yaml"


def test_definitions_load():
    """Dagster can load the code location, as `dagster dev` does on startup."""
    Definitions.validate_loadable(defs)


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

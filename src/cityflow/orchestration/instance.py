"""Check that Dagster runs with the one-run limit from dagster.yaml.

Dagster reads dagster.yaml only from the folder in DAGSTER_HOME. If the
variable is not set, `dagster dev` uses a temporary folder with default
settings, and runs are no longer limited to one at a time
(docs/orchestration.md, section 7).
"""

import os
from pathlib import Path

from dagster import DagsterInstance, QueuedRunCoordinator


class DagsterHomeError(RuntimeError):
    """DAGSTER_HOME does not give Dagster the one-run limit."""


def check_dagster_home(environ=os.environ) -> Path:
    """Return the DAGSTER_HOME folder, or raise DagsterHomeError.

    We load the instance the same way Dagster does and look at the run
    coordinator it gets, instead of comparing folder paths. This works for
    any install and any copy of dagster.yaml.
    """
    value = environ.get("DAGSTER_HOME")
    if not value:
        raise DagsterHomeError("DAGSTER_HOME is not set. Set it to the absolute path of orchestration/.")

    home = Path(value)
    if not home.is_absolute():
        raise DagsterHomeError(f"DAGSTER_HOME must be an absolute path, got: {value}")
    if not (home / "dagster.yaml").is_file():
        raise DagsterHomeError(f"No dagster.yaml in DAGSTER_HOME: {value}")

    instance = DagsterInstance.from_config(str(home))
    try:
        coordinator = instance.run_coordinator
        has_limit = (
            isinstance(coordinator, QueuedRunCoordinator)
            and coordinator.get_run_queue_config().max_concurrent_runs == 1
        )
    finally:
        instance.dispose()

    if not has_limit:
        raise DagsterHomeError(f"dagster.yaml in {value} does not set max_concurrent_runs: 1")
    return home

"""Check that DAGSTER_HOME points to a dagster.yaml with the one-run limit.

Dagster reads dagster.yaml only from the folder in DAGSTER_HOME. If the
variable is not set, `dagster dev` uses a temporary folder with default
settings, and runs are no longer limited to one at a time
(docs/orchestration.md, section 7).
"""

import os
from pathlib import Path

import yaml


class DagsterHomeError(RuntimeError):
    """DAGSTER_HOME does not give Dagster the one-run limit."""


def check_dagster_home(environ=os.environ) -> Path:
    """Return the DAGSTER_HOME folder, or raise DagsterHomeError.

    This runs every time the code location is loaded, including in every run
    worker, so it only reads dagster.yaml. Building a DagsterInstance here
    would open Dagster's SQLite databases each time.

    It checks this process's environment, not the instance that the webserver
    and the daemon already use.
    """
    value = environ.get("DAGSTER_HOME")
    if not value:
        raise DagsterHomeError("DAGSTER_HOME is not set. Set it to the absolute path of orchestration/.")

    home = Path(value)
    if not home.is_absolute():
        raise DagsterHomeError(f"DAGSTER_HOME must be an absolute path, got: {value}")

    config_path = home / "dagster.yaml"
    if not config_path.is_file():
        raise DagsterHomeError(f"No dagster.yaml in DAGSTER_HOME: {value}")

    try:
        config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    except yaml.YAMLError as error:
        raise DagsterHomeError(f"dagster.yaml in {value} is not valid YAML: {error}") from error

    if not _has_one_run_limit(config):
        raise DagsterHomeError(f"dagster.yaml in {value} does not set max_concurrent_runs: 1")
    return home


def _has_one_run_limit(config: object) -> bool:
    """Tell whether the run_coordinator section is a queue limited to one run."""
    match config:
        case {
            "run_coordinator": {
                "class": "QueuedRunCoordinator",
                "config": {"max_concurrent_runs": 1},
            }
        }:
            return True
        case _:
            return False

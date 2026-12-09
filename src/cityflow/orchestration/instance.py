"""Startup check that Dagster runs with the tracked instance settings.

Dagster reads `dagster.yaml` only from the folder named in `DAGSTER_HOME`.
Without it, `dagster dev` uses a temporary instance with default settings, so
the one-run limit in `orchestration/dagster.yaml` is silently lost and two runs
can write to the DuckDB file at the same time (docs/orchestration.md, section 7).
"""

import os
from collections.abc import Mapping
from pathlib import Path

from cityflow.build_manifest import PROJECT_ROOT

TRACKED_DAGSTER_HOME = PROJECT_ROOT / "orchestration"


class DagsterHomeError(RuntimeError):
    """DAGSTER_HOME does not point at the tracked orchestration/ folder."""


def check_dagster_home(environ: Mapping[str, str] = os.environ) -> Path:
    """Return the DAGSTER_HOME folder, or raise DagsterHomeError.

    Called when the code location is loaded, which happens both when
    `dagster dev` starts and in every run worker, so no run can start with the
    wrong instance settings.
    """
    value = environ.get("DAGSTER_HOME", "")
    if value and Path(value).resolve() == TRACKED_DAGSTER_HOME.resolve():
        return TRACKED_DAGSTER_HOME
    raise DagsterHomeError(
        f"DAGSTER_HOME is {value or 'not set'}; set it to {TRACKED_DAGSTER_HOME} "
        "so Dagster applies orchestration/dagster.yaml (one-run limit)."
    )

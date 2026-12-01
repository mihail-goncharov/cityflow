"""The dbt project Dagster loads Gold from (docs/gold.md, docs/orchestration.md)."""

from pathlib import Path

from dagster_dbt import DbtProject

DBT_PROJECT_DIR = Path(__file__).resolve().parents[1] / "dbt"

# dagster-dbt reads dbt/target/manifest.json, which `dbt parse` writes, to draw
# the dbt models as assets. profiles.yml lives in the project folder too.
dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR, profiles_dir=DBT_PROJECT_DIR)

# Under `dagster dev`, parse the project at startup so the manifest is never
# stale. Elsewhere (tests, deployment) it must be parsed beforehand.
dbt_project.prepare_if_dev()

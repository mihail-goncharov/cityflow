"""Dashboard settings, read from the environment in one place."""

import os
from dataclasses import dataclass
from pathlib import Path

# src/cityflow/dashboard/config.py: three levels up is the repository root.
PROJECT_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_DUCKDB_PATH = PROJECT_ROOT / "dbt" / "cityflow.duckdb"


@dataclass(frozen=True)
class Settings:
    duckdb_path: Path
    title: str = "Cityflow Analytics"
    cache_ttl_seconds: int = 600


def load_settings() -> Settings:
    """Read the environment on each call, so tests can change it."""
    path = os.environ.get("CITYFLOW_DUCKDB_PATH") or DEFAULT_DUCKDB_PATH
    return Settings(duckdb_path=Path(path))


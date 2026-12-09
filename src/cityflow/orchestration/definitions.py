"""Dagster code location for CityFlow."""

from dagster import Definitions

from cityflow.orchestration.instance import check_dagster_home

check_dagster_home()

defs = Definitions()

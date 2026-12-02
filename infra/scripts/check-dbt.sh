#!/usr/bin/env bash
# Build and test Gold against synthetic Silver data, without external services.
# Install dependencies first with: uv sync --locked --group ci
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
dbt_check_dir=$(mktemp -d)
trap 'rm -rf "$dbt_check_dir"' EXIT

export DBT_SEND_ANONYMOUS_USAGE_STATS=false

for variant in trips empty; do
  echo "Checking dbt with the $variant Silver fixture."
  uv run --no-sync python -m cityflow.gold.fixture \
    "$dbt_check_dir/$variant" --variant "$variant"

  # Always use a fresh local database and the committed profile, including when
  # run locally with application environment variables already set.
  export CITYFLOW_SILVER_ROOT="$dbt_check_dir/$variant/silver/nyc_tlc/yellow_taxi"
  export CITYFLOW_DUCKDB_PATH="$dbt_check_dir/$variant.duckdb"

  # build parses/compiles the project, loads seeds, builds models and runs both
  # unit and data tests. Keep diagnostics outside the temporary data directory.
  uv run --no-sync dbt build \
    --project-dir dbt --profiles-dir dbt --target dev \
    --no-partial-parse \
    --vars '{source_months: ["2025-01"]}' \
    --target-path "$PWD/dbt/target/ci/$variant" \
    --log-path "$PWD/dbt/logs/ci/$variant"
done

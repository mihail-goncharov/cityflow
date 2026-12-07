# CityFlow Dagster image: the pipeline code, its locked dependencies and the
# dbt project. The dagster-webserver and dagster-daemon services in
# compose.yaml both run it (docs/orchestration.md, section 10).
FROM python:3.13-slim

# uv, the same minor version the project is built and locked with.
COPY --from=ghcr.io/astral-sh/uv:0.12 /uv /usr/local/bin/uv

# The code runs as an unprivileged user. Its UID owns the data folders the
# services write to: run history and the Gold DuckDB file (.env.example).
RUN useradd --create-home --uid 10002 cityflow

# PYTHONPATH: orchestration/ sits at the repository root, outside src/
# (pyproject.toml), so it is imported from /app.
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    PYTHONPATH=/app

WORKDIR /app

# Dependencies first, without the project, so a code change does not reinstall
# them. Only the runtime dependencies: no dev or CI groups.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project

# The repository layout is kept: cityflow finds docs/source_manifest.json from
# its own location (cityflow.build_manifest.PROJECT_ROOT).
COPY src ./src
COPY orchestration ./orchestration
COPY dbt ./dbt
COPY docs/source_manifest.json ./docs/source_manifest.json
RUN uv sync --locked --no-dev \
    && chown -R cityflow:cityflow /app

USER cityflow

# Dagster reads dbt/target/manifest.json when it loads the code. Parsing needs no
# data and no credentials (docs/gold.md, section 2). DuckDB's httpfs extension,
# which the rustfs dbt target uses to read Silver, is installed now, so a run
# does not download it.
RUN dbt parse --project-dir dbt --profiles-dir dbt --quiet \
    && python -c "import duckdb; duckdb.sql('INSTALL httpfs')"

# CityFlow dashboard image: the Streamlit app and its locked dependencies.
# It reads only the Gold DuckDB file, mounted read-only by the dashboard
# service in compose.yaml (docs/dashboard.md, section 11).
# Build from the repository root: docker build -f infra/docker/dashboard.Dockerfile .
FROM python:3.13-slim

# uv, the same minor version as the Dagster image.
COPY --from=ghcr.io/astral-sh/uv:0.12 /uv /usr/local/bin/uv

# The app runs as an unprivileged user. It only reads Gold, so it owns no
# data folder.
RUN useradd --create-home --uid 10003 cityflow

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH=/opt/venv/bin:$PATH \
    CITYFLOW_DUCKDB_PATH=/gold/cityflow.duckdb

WORKDIR /app

# Dependencies first, without the project, so a code change does not reinstall
# them. Only the runtime dependencies: no dev or CI groups. The project has one
# dependency list, so Dagster and dbt are installed too, though unused here.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project

# The dashboard needs only the cityflow package.
COPY src ./src
RUN uv sync --locked --no-dev

USER cityflow

EXPOSE 8501

# headless: no browser and no e-mail prompt; 0.0.0.0: reachable through the
# published port; no usage statistics are sent. serverAddress only sets the
# URL printed at start: without it Streamlit asks an outside service for the
# machine's public IP. The code in the image never changes, so files are not
# watched for a reload. The viewer toolbar leaves out developer items such as
# the "Deploy" button, which mean nothing to someone reading the dashboard.
CMD ["streamlit", "run", "src/cityflow/dashboard/app.py", \
     "--server.headless=true", \
     "--server.address=0.0.0.0", \
     "--server.port=8501", \
     "--server.fileWatcherType=none", \
     "--client.toolbarMode=viewer", \
     "--browser.serverAddress=localhost", \
     "--browser.gatherUsageStats=false"]

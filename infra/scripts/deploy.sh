#!/usr/bin/env bash
# Deploy an approved commit of main to CityFlow VM 110.
#
# Usage: deploy.sh [<commit>]   (default: the latest origin/main)
#
# Runs on VM 110 as alex (must have Docker access). Builds the images, starts
# or updates every service, waits until each one is healthy and checks that
# Dagster and Streamlit answer. If the new version does not come up, it
# redeploys the commit that ran before and exits with an error. The local .env
# and the data under CITYFLOW_DATA_DIR are never changed.
set -euo pipefail

PROJECT_DIR=/home/alex/projects/cityflow
PROFILES=(--profile orchestration --profile dashboard)
HEALTH_TIMEOUT=300       # seconds for every service to become healthy
RUN_WAIT_ATTEMPTS=60     # wait up to 10 minutes for a Dagster run to finish
RUN_WAIT_SECONDS=10

# Prints the number of active Dagster runs.
COUNT_RUNS='
from dagster import DagsterInstance, DagsterRunStatus as Status, RunsFilter
active = RunsFilter(statuses=[Status.STARTING, Status.STARTED, Status.CANCELING])
print(DagsterInstance.get().get_runs_count(active))
'
CHECK_URL='import sys, urllib.request; urllib.request.urlopen(sys.argv[1], timeout=10)'

compose() {
  docker compose "${PROFILES[@]}" "$@"
}

# Run Python inside a service. </dev/null: `exec` must not read this script's
# own input.
python_in() {
  local service="$1"
  shift
  compose exec -T "$service" python -c "$@" </dev/null
}

# set -e does not apply inside a function called from `if`, so the functions
# below return errors explicitly.

# Check out a commit and build its images. Running containers are not touched.
prepare() {
  git switch --quiet --detach "$1" || return 1
  compose config --quiet || return 1
  compose build || return 1
}

# Replace the containers and check them. The URLs are asked from inside the
# containers, so DAGSTER_BIND_IP and DASHBOARD_BIND_IP do not matter.
activate() {
  compose up -d --wait --wait-timeout "$HEALTH_TIMEOUT" || return 1
  python_in dagster-webserver "$CHECK_URL" http://127.0.0.1:3000/server_info || return 1
  # /server_info answers even when the pipeline code does not load.
  python_in dagster-webserver 'import orchestration.definitions' || return 1
  python_in dashboard "$CHECK_URL" http://127.0.0.1:8501/_stcore/health || return 1
}

# Runs execute inside the daemon container, so replacing it would kill them.
wait_for_dagster_runs() {
  local attempt count running
  running="$(compose ps --services --status running)" || return 1
  grep -qx dagster-daemon <<<"$running" || return 0
  for ((attempt = 1; attempt <= RUN_WAIT_ATTEMPTS; attempt++)); do
    if ! count="$(python_in dagster-daemon "$COUNT_RUNS")"; then
      echo 'Warning: could not ask Dagster for active runs; continuing.' >&2
      return 0
    fi
    if [[ "$count" == 0 ]]; then
      return 0
    fi
    echo "Waiting for $count active Dagster run(s) to finish"
    sleep "$RUN_WAIT_SECONDS"
  done
  echo 'A Dagster run is still active. Wait for it or cancel it in the Dagster UI.' >&2
  return 1
}

data_dir() {
  local value
  value="$(sed -n 's/^CITYFLOW_DATA_DIR=//p' .env | tail -n 1 | tr -d "\r\"'")"
  printf '%s\n' "${value:-./.local/data}"
}

has_gold() {
  [[ -f "$1/gold/cityflow.duckdb" ]]
}

has_rustfs_data() {
  [[ -n "$(ls -A "$1/rustfs" 2>/dev/null)" ]]
}

main() {
  local target previous data gold_before=no rustfs_before=no

  cd "$PROJECT_DIR"

  # One deployment at a time; the lock is released when the script exits.
  exec 9>.git/cityflow-deploy.lock
  flock --nonblock 9 || { echo 'Another deployment is running' >&2; exit 1; }

  git fetch --prune origin main
  target="$(git rev-parse --verify --quiet "${1:-origin/main}^{commit}")" \
    || { echo "Unknown commit: ${1:-origin/main}" >&2; exit 1; }
  if ! git merge-base --is-ancestor "$target" origin/main; then
    echo "Refusing to deploy $target: it is not a commit of origin/main" >&2
    exit 1
  fi
  if [[ ! -f .env ]]; then
    echo 'Missing local .env on VM 110' >&2
    exit 1
  fi

  previous="$(git rev-parse HEAD)"
  data="$(data_dir)"
  if has_gold "$data"; then gold_before=yes; fi
  if has_rustfs_data "$data"; then rustfs_before=yes; fi
  echo "Deploying $target (running: $previous); Gold: $gold_before, RustFS data: $rustfs_before"

  # Until activate, nothing that runs has changed: only go back to the code.
  if ! prepare "$target" || ! wait_for_dagster_runs; then
    git switch --quiet --detach "$previous"
    echo 'Deployment stopped before any service was changed.' >&2
    exit 1
  fi

  if ! activate; then
    compose ps --all >&2 || true
    compose logs --tail 30 >&2 || true
    echo "Deployment failed; rolling back to $previous" >&2
    if prepare "$previous" && activate; then
      echo 'Rollback complete; the previous version is running.' >&2
    else
      echo 'Rollback failed too: follow docs/deployment.md, section 7.' >&2
    fi
    exit 1
  fi

  if [[ "$gold_before" == yes ]] && ! has_gold "$data"; then
    echo "The Gold file in $data/gold is gone after the deployment" >&2
    exit 1
  fi
  if [[ "$rustfs_before" == yes ]] && ! has_rustfs_data "$data"; then
    echo "The RustFS data in $data/rustfs is gone after the deployment" >&2
    exit 1
  fi

  compose ps
  echo "CityFlow deploy complete: $target"
}

# Called on the last line, so bash has read the whole file before it runs.
main "$@"

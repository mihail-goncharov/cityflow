# Deployment

How CityFlow is checked, deployed, verified and rolled back. Runner
registration, secret setup and each CI check are described in detail in
[`ci-cd-setup.md`](ci-cd-setup.md).

## 1. Environments

The same `compose.yaml` and the same code run everywhere; only `.env` and the
data folder differ.

| Environment | Where | How services run | RustFS reached at |
|---|---|---|---|
| Local | developer laptop | CLIs and `dagster dev`, or Compose | local Compose `rustfs`, or the dev VM through an SSH tunnel |
| Dev server | CityFlow VM (Proxmox homelab), reached over Tailscale | Compose, deployed by CD | `http://rustfs:9000` inside Compose |
| CI | runner VM, label `cityflow-ci` | job container, no Compose services | moto (in-memory S3) in tests |
| Cloud (optional) | any VM with Docker | Compose, the same as the dev server | inside Compose |

## 2. CI/CD workflow

```mermaid
flowchart TB
    DEV["Developer"] -->|push branch| PR["Pull request to main"]
    PR --> CI

    subgraph CI["CI job on cityflow-ci (.forgejo/workflows)"]
        direction TB
        C1["checkout"] --> C2["ShellCheck"] --> C3["Gitleaks<br/>(changed commits)"]
        C3 --> C4["Compose config check"] --> C5["uv lock --check<br/>uv sync --locked"]
        C5 --> C6["pip-audit"] --> C7["Ruff, mypy"]
        C7 --> C8["pytest: unit + integration<br/>(moto S3, real dbt build)<br/>coverage ≥ 80%"]
        C8 --> C9["upload coverage report"]
    end

    CI -->|any check fails| FAIL["PR blocked,<br/>no deploy"]
    CI -->|green| REVIEW["Mentor review<br/>and merge"]
    REVIEW -->|push to main| CI2["CI runs again on main"]
    CI2 -->|"green, and<br/>ENABLE_DEPLOY = true"| DEPLOY

    subgraph DEPLOY["deploy job"]
        direction TB
        D1["load SSH key and known_hosts<br/>from Forgejo secrets"] --> D2["SSH over Tailscale<br/>to the CityFlow VM"]
        D2 --> D3["git fetch, merge --ff-only<br/>origin/main"] --> D4["infra/scripts/deploy.sh:<br/>compose config, compose up"]
    end

    DEPLOY --> VERIFY["docker compose ps:<br/>services healthy"]
```

- **Triggers.** Every pull request to `main` and every push to `main`.
- **Deploy only after green CI.** The deploy job `needs` the CI job, runs only
  for a push to `main` (never for a pull request) and only when the repository
  variable `ENABLE_DEPLOY` is `true`.
- **The approved revision.** The VM fast-forwards to `origin/main`; a
  non-fast-forward (a rewritten `main`) fails instead of deploying something
  unexpected.
- **A failing check fails the job.** Every step runs with
  `set -euo pipefail`, and Ruff, mypy, pytest, the coverage gate, Gitleaks,
  pip-audit, ShellCheck and the Compose check all exit non-zero on a problem.

## 3. Secrets and access

| Name | Kind | Purpose |
|---|---|---|
| `DEPLOY_SSH_PRIVATE_KEY` | Forgejo Actions secret | dedicated deploy key, accepted only by the VM's deploy account |
| `DEPLOY_KNOWN_HOSTS` | Forgejo Actions secret | the VM's verified SSH host key; `StrictHostKeyChecking=yes` |
| `DEPLOY_HOST` | Forgejo Actions variable | the VM's Tailscale IP |
| `ENABLE_DEPLOY` | Forgejo Actions variable | `true` turns the deploy job on |
| RustFS and S3 keys | `.env` on the VM only | never in Git, never in CI |

Secrets are never printed: the deploy step writes the key to a file with mode
`600` and passes only paths to `ssh`. Gitleaks checks every commit, so a
credential committed by mistake fails CI. `.env` is ignored by Git and only
[`.env.example`](../.env.example), without values, is committed.

## 4. Services and persistent data

| Service | Compose profile | Health check | Data on the host |
|---|---|---|---|
| `rustfs` | default | `GET /health` on port 9000 | `CITYFLOW_DATA_DIR/rustfs` |
| `dagster-webserver` | `orchestration` | `GET /server_info` on port 3000 | `CITYFLOW_DATA_DIR/dagster` (run history), `CITYFLOW_DATA_DIR/gold` |
| `dagster-daemon` | `orchestration` | `dagster-daemon liveness-check` | the same folders |
| `dashboard` | `dashboard` | `GET /_stcore/health` on port 8501 | `CITYFLOW_DATA_DIR/gold`, read-only |

All data lives in bind-mounted host folders under `CITYFLOW_DATA_DIR`
(`/srv/cityflow` on the VM), not inside containers or named volumes. Building
new images and recreating containers therefore keeps RustFS objects, the
Dagster run history and the Gold DuckDB file. **Never** run
`docker compose down -v` or delete `CITYFLOW_DATA_DIR` on the server; back it
up instead.

## 5. Deploying by hand

On the VM, from the project folder, with `.env` in place:

```bash
git fetch --prune origin main
git switch main
git merge --ff-only origin/main
docker compose config --quiet
docker compose --profile orchestration --profile dashboard up -d --build
```

`--build` rebuilds the Dagster and dashboard images from the checked-out
revision; Compose recreates only the containers whose image or configuration
changed.

## 6. Verifying a deployment

```bash
# Every service should be "running (healthy)".
docker compose --profile orchestration --profile dashboard ps

# Dagster and Streamlit answer on the VM.
curl --fail --silent http://127.0.0.1:3000/server_info
curl --fail --silent http://127.0.0.1:8501/_stcore/health

# The deployed revision.
git rev-parse --short HEAD
```

Then open the Dagster UI and the dashboard through the tunnel
(`ssh -L 3000:127.0.0.1:3000 -L 8501:127.0.0.1:8501 <user>@cityflow-dev`):
Dagster shows the asset graph and the run history, and the dashboard's
**Pipeline status** page shows the same last build and months as before the
deployment, which confirms that the data survived it.

## 7. Rollback

A rollback redeploys an earlier revision; it never touches the data folders.

1. Find the last good revision on the VM: `git log --oneline -10`.
2. Check it out and redeploy it:

   ```bash
   git switch --detach <last-good-commit>
   docker compose --profile orchestration --profile dashboard up -d --build
   ```

3. Verify it as in section 6.
4. Fix `main` through a pull request that reverts the bad commit
   (`git revert <bad-commit>`), so the next deployment does not bring it back.
   The next successful deployment switches the VM back to `main`.

If a release changed the Gold tables (new dbt models or columns), rebuild Gold
after the rollback by materializing `gold_marts` in Dagster, so the dashboard
reads tables that match its code.

## 8. Current state and planned changes

- `deploy.sh` currently reconciles only the `rustfs` service; Dagster and the
  dashboard are updated with the Compose command in section 5.
- Planned (Epic 8, Task 8.5): split the workflow into `ci.yaml` and
  `deploy.yaml`, deploy every service, and check the health of Streamlit and
  Dagster automatically after each deployment.
- Hardening for later: a least-privilege deploy account with a forced command,
  pinned image digests, and scheduled backups of `CITYFLOW_DATA_DIR` with a
  tested restore.

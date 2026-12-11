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

    subgraph CI["ci.yaml: job ci on cityflow-ci"]
        direction TB
        C1["checkout"] --> C2["ShellCheck, Gitleaks,<br/>Compose config check"]
        C2 --> C3["uv, Python 3.13,<br/>uv sync --locked"] --> C4["pip-audit"]
        C4 --> C5["Ruff lint + format,<br/>mypy"] --> C6["unit tests<br/>(coverage)"]
        C6 --> C7["integration tests<br/>(moto S3, Dagster, dbt)<br/>coverage ≥ 80%"]
        C7 --> C8["dbt build + tests<br/>on the fixture"] --> C9["RustFS tests against<br/>a temporary RustFS"]
    end

    CI -->|any check fails| FAIL["PR blocked,<br/>no deploy"]
    CI -->|green| REVIEW["Mentor review<br/>and merge"]
    REVIEW -->|push to main| CI2["ci.yaml runs again on main"]
    CI2 -->|"green, and<br/>ENABLE_DEPLOY = true"| DEPLOY

    subgraph DEPLOY["deploy.yaml (called with the checked commit)"]
        direction TB
        D1["SSH key and known_hosts<br/>from Forgejo secrets"] --> D2["SSH over Tailscale<br/>to the CityFlow VM"]
        D2 --> D3["deploy.sh: commit must be<br/>on origin/main; build its images"]
        D3 --> D6["wait for active<br/>Dagster runs"]
        D6 --> D4["compose up -d --wait<br/>(healthy)"]
        D4 --> D5["Dagster /server_info,<br/>Streamlit /_stcore/health,<br/>data still there"]
    end

    D3 -->|build fails| STOP["job fails, services<br/>untouched"]
    D6 -->|still active after 10 min| STOP
    D4 -->|not healthy| ROLLBACK["redeploy the previous<br/>commit, job fails"]
    D5 -->|no answer| ROLLBACK
    D5 -->|ok| DONE["deployed"]
```

- **Two workflows.** `ci.yaml` runs the checks; `deploy.yaml` deploys. `ci.yaml`
  calls `deploy.yaml` as a reusable workflow (`uses:` with `secrets: inherit`),
  and `deploy.yaml` can also be started by hand for a redeploy or rollback.
- **Triggers.** Every pull request to `main` and every push to `main`.
- **Deploy only after green CI.** The deploy job `needs` the CI job, runs only
  for a push to `main` (never for a pull request) and only when the repository
  variable `ENABLE_DEPLOY` is `true`. A deployment started by hand asks Forgejo
  for the commit's CI result first and refuses a commit whose CI did not pass.
- **The approved revision.** CI passes the exact commit it checked
  (`forgejo.sha`); `deploy.sh` refuses any commit that is not on `origin/main`
  and deploys that commit, not whatever `main` points to a minute later.
- **A failing check fails the job.** Every step runs with
  `set -euo pipefail`, and Ruff, mypy, pytest, the coverage gate, dbt, Gitleaks,
  pip-audit, ShellCheck and the Compose check all exit non-zero on a problem.
- **Docker images.** Job containers on `cityflow-ci` have no Docker daemon, so
  `deploy.sh` builds the images on the VM before replacing any container. The
  "Build Docker images" step in `ci.yaml` builds them in CI when the variable
  `CI_DOCKER_BUILD` is `true` on a runner that has Docker.
- **One deployment at a time.** `deploy.sh` holds a lock on the VM; a second
  deployment fails at once instead of mixing with the first.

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

The easiest way is **Actions > CityFlow deploy > Run workflow** in Forgejo,
on the `main` branch, with an empty `ref` (latest `main`) or the full hash of a
commit of `main`. It refuses a commit whose CI did not pass on `main`, then runs
the same `deploy.sh` as the automatic deployment.

Without Forgejo, directly on the VM (this skips the CI check), from the project folder, with `.env` in place:

```bash
git fetch --prune origin main
bash infra/scripts/deploy.sh            # latest origin/main
bash infra/scripts/deploy.sh <commit>   # a given commit of main
```

`deploy.sh` does, in order:

1. refuses a commit that is not on `origin/main`, or a VM without `.env`;
2. records the running commit and whether the Gold file and RustFS data exist;
3. checks out the commit (detached), validates the Compose configuration and
   builds the Dagster and dashboard images;
4. waits up to 10 minutes for active Dagster runs, because replacing the daemon
   container would stop them;
5. `docker compose --profile orchestration --profile dashboard up -d --wait`:
   Compose recreates only changed containers and waits up to 5 minutes until
   every service reports `healthy`;
6. asks Dagster (`/server_info`) and Streamlit (`/_stcore/health`) for their
   health from inside their containers, and checks that the Dagster code loads
   (`/server_info` answers even when it does not);
7. checks that the Gold file and RustFS data are still there.

Any failure fails the job. In steps 1 to 4 the running services have not been
touched. If step 5 or 6 fails, `deploy.sh` redeploys the commit recorded in
step 2. Step 7 only reports: lost data must be looked at by a person.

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

A rollback redeploys an earlier commit of `main`; it never touches the data
folders.

**Automatic.** When the new version does not become healthy, `deploy.sh`
redeploys the commit that was running before and the job fails. A failed build
changes no running service, so there is nothing to roll back.
Nothing has to be done on the VM; fix `main` and push again.

**Manual**, when a deployment succeeded but the new version is wrong:

1. Find the last good commit: the previous successful run of **CityFlow
   deploy** in Forgejo Actions shows it, or `git log --oneline -10 origin/main`.
2. Run **Actions > CityFlow deploy > Run workflow** with its full hash as `ref`.
   Without Forgejo, on the VM: `bash infra/scripts/deploy.sh <last-good-commit>`.
3. Verify it as in section 6.
4. Fix `main` through a pull request that reverts the bad commit
   (`git revert <bad-commit>`), so the next deployment does not bring it back.

If a release changed the Gold tables (new dbt models or columns), rebuild Gold
after the rollback by materializing `gold_marts` in Dagster, so the dashboard
reads tables that match its code.

## 8. Limitations and next steps

- Images are built on the VM, not in CI, until the runner provides Docker
  (then set `CI_DOCKER_BUILD=true`). A broken Dockerfile is therefore found at
  deployment time; the deployment then fails and the old version keeps running.
- A Dagster run stuck in "Started" blocks deployments: cancel it in the UI.
- `deploy.sh` stays on a detached commit, so `git status` on the VM shows
  `HEAD detached at <commit>`. That is expected: it is the deployed version.
- Hardening for later: a least-privilege deploy account with a forced command,
  pinned image digests, image vulnerability scanning, and scheduled backups of
  `CITYFLOW_DATA_DIR` with a tested restore.

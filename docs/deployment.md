# Continuous deployment

Every merge is deployed by itself. A merge into `develop` updates the development stack; a merge into `main` (the promotion pull request, the only gate to production) updates production. Tests stay on GitHub's machines; the deployment runs on a self-hosted runner in WSL, the only machine that can reach the local stacks.

```text
feature branch → PR to develop → CI (tests.yml, security.yml) → merge
    → deploy.yml on the runner → deploy.py --environment dev   → development clone   (autorizacoes_dev)
develop → promotion PR to main → CI → review → merge
    → deploy.yml on the runner → deploy.py --environment prod  → production clone    (autorizacoes_prod)
```

After each merge, `.github/workflows/delete-merged-branch.yml` deletes the pull request's head branch. It never deletes `main` or `develop`, a branch from a fork, or a branch that another open pull request still uses. Keep GitHub's *Automatically delete head branches* setting off: it deleted `develop` when a promotion was merged.

## What a deployment does

`deploy.py`, one step at a time, logged in the workflow run:

| Step | Detail |
|---|---|
| Lock | One deployment per environment: a file lock, plus the workflow's `concurrency` group (a newer push waits, never cancels). |
| Check the clone | It must be on its branch (`develop` / `main`), without changes to tracked files, and able to fast-forward to the commit. Otherwise nothing changes. A queued job for a commit older than the one already in the clone (after a manual `git pull`, or two quick merges) ends successfully without touching anything. |
| Quiesce | Pauses `authorization_batch_bronze` and waits (up to 30 min) until no task is running. A run waiting for a low-volume review may stay deferred: the triggerer resumes it after the restart. Batches that land meanwhile queue and run after the unpause. |
| Update the code | Fetches the commit from the runner's own checkout (no credentials needed in the clone) and fast-forwards. |
| Dependencies and units | Only when their files changed: `requirements*.txt`, `ops/systemd*`, `ops/install.sh`, `ops/prod.sh`. Development reruns `ops/install.sh --no-start`; production updates its environments and `ops/prod.sh units`. |
| Migrations | Pending migrations are applied automatically (`migrate.py --expect-database`). In production a `pg_dump` backup comes first, in `~/backups/card-authorization-pipeline/` (last 5 kept); if no `pg_dump` at least as new as the server exists, in WSL or in `C:\Program Files\PostgreSQL`, nothing is migrated. |
| dbt and Tableau | When `dbt/` changed: `dbt build --target dev|prod`, then the extract. An extract held open by Tableau is a warning, not a failure: the next batch rebuilds it. |
| Restart and health | Restarts the environment's target and waits (up to 5 min) for Airflow's metadatabase and scheduler to be healthy, the ingestion API, and (dev) the control panel; then checks that the DAGs import without errors. |
| Finish | Unpauses the DAG and records the deployment in `audit.deployments` (migration 007): commit, previous commit, migrations applied, backup file, workflow run, outcome. |

While it runs, `deploy.py` also rewrites `~/.local/state/card-authorization-pipeline/deploy-<environment>.progress.json` after each step and log line. The control panel's [Release page](release-page.md) reads it to show the deployment live; the file is only a view, and a failure to write it never stops a deployment.

### When it fails

The deployment is recorded as `failed` and an email "Deployment failed" reaches the Mailpit inbox (subject with `· prod` in production). If the code had not changed yet, the DAG is unpaused again. If it had, the DAG stays paused so no batch runs on a half-updated stack: fix the cause (the email and the run log say what) and re-run the workflow from the Actions tab, or push the fix.

A run can also stop without recording anything: the runner loses its machine (the WSL shut down, the PC slept). The clone may then already hold the new commit while dbt or the extract never ran. A re-run compares the commit with the **last successful deployment** in `audit.deployments`, not with the clone, so it redoes every step since then instead of finding nothing to do.

## Releases and rollback

A production deployment is tagged as a GitHub release with a semantic version (`vX.Y.Z`). **Actions → Rollback** puts an environment back on an earlier release or commit, unless that would leave the database ahead of the code (migrations only go forward). See [releases and rollback](rollback.md).

## One-time setup

1. GitHub → **Settings → Actions → Runners → New self-hosted runner**, Linux. Copy only the token from the `./config.sh` line.
2. In Ubuntu, from the development clone: `bash ops/runner-install.sh <token>`. It installs `libicu` (needed by the runner) with `sudo apt-get` when it is missing.
3. Keep WSL running with no terminal open: add `instanceIdleTimeout=-1` under `[general]` in `%USERPROFILE%\.wslconfig`, then `wsl --shutdown` once. By default WSL stops the distro 15 seconds after the last terminal closes, systemd services included, and that stops the runner in the middle of a deployment ([WSL settings](https://github.com/MicrosoftDocs/WSL/blob/main/WSL/wsl-config.md)).

The runner (pinned version, checksum-verified) runs as the systemd user service `auth-actions-runner`, as your user, so it can restart the services and read `~/.pgpass`. It shows as `<host>-wsl` with the label `cap-deploy`.

## Security

- Only `deploy.yml` asks for `cap-deploy`, and it runs on pushes to `develop` and `main` (that is, after a merge) or by hand. Pull-request workflows run on GitHub-hosted machines and never check out code onto the runner.
- Pull requests from forks never reach the runner: they run on GitHub-hosted machines, and `deploy.yml` only runs on pushes to `develop` and `main`. For a public repository, also keep *Settings → Actions → Fork pull request workflows* on *Require approval for all outside collaborators*, and review workflow changes like any other code.
- No secret goes to GitHub: the runner uses the local `~/.pgpass` and Airflow password files. Its own registration is stored in `~/actions-runner`.
- The checkout never keeps the workflow token (`persist-credentials: false`).

## Removing the runner

`bash ops/runner-install.sh --remove <token>`, with the removal token from the runner's page on GitHub.

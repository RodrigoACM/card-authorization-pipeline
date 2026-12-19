# The Release page

http://127.0.0.1:8090/release follows one change from its pull request to production while it happens. It is meant for demos of the CD flow: leave it open next to GitHub and a terminal, merge, and watch each stage light up.

| Stage | Done when | Source |
| --- | --- | --- |
| Pull request | opened into `develop` | GitHub: pull requests |
| CI checks | every job of its pull-request workflow runs passed | GitHub: Actions runs and jobs |
| Merge into develop | merged | GitHub: pull requests |
| Deploy development | `deploy.py` finished on the merge commit | progress file, else the Deploy workflow run |
| Promotion PR | a `develop` → `main` pull request carries the change | GitHub: pull requests |
| Your approval | the promotion is merged (the only gate to production) | GitHub: pull requests |
| Deploy production | `deploy.py` finished on the promotion's merge commit, backup and migrations included | progress file, else the Deploy workflow run |
| Release | the `vX.Y.Z` tag points at that commit | GitHub: releases |
| Delete the branch | the head branch no longer exists (the *Delete merged branch* workflow removes it after the merge) | GitHub: branches |

By default it follows the latest pull request into `develop`; the selector picks an earlier one. The promotion is the first `develop` → `main` pull request that is still open or merged after the change.

Above the stages, each environment shows its version with the short commit beside it: production the release tag that points at its commit, development the same tag or, when it is ahead, the next patch with `-dev` (for example `v1.0.1-dev`). The commit is the one its clone is on (`git log -1` in `AUTH_DEV_DIR` and `AUTH_PROD_DIR`). The card flashes when the commit changes. Below, *Deployment steps* lists each step of the latest deployment of development or production with its duration and last log lines; it switches to production by itself when a production deployment starts. *Live activity* lists every change seen while the page is open, and the important ones also pop up at the bottom of the screen.

## Sources, all read only

- **Progress files.** `deploy.py` rewrites `~/.local/state/card-authorization-pipeline/deploy-dev.progress.json` and `deploy-prod.progress.json` after each step and log line. The page reads them every 1.5 seconds through `/api/release/local`. A development deployment restarts the panel itself; the page waits and carries on.
- **GitHub.** `/api/release` reads the REST API every 3 seconds while a stage is running and every 8 seconds otherwise. Answers are cached by ETag, and GitHub does not count a `304 Not Modified` against the hourly limit. The header pill shows how many calls are left.

The panel never writes to GitHub and never connects to `autorizacoes_prod`: production appears only through its clone's commit and its progress file.

## The read-only token

The GitHub stages read the REST API with a read-only token: unauthenticated calls are limited to 60 an hour, and a private repository needs one anyway. Without it, the page still shows both environments and their deployments.

1. On GitHub: *Settings → Developer settings → Personal access tokens → Fine-grained tokens → Generate new token*.
2. Repository access: *Only select repositories* → `card-authorization-pipeline`.
3. Repository permissions, all **Read-only**: *Actions*, *Contents*, *Metadata*, *Pull requests* (fine-grained tokens have no *Checks* permission, so CI is read from the Actions runs).
4. Save it in WSL, outside Git (paste it at the prompt; it is not echoed or kept in the shell history):

   ```bash
   read -rsp 'Token: ' t && install -m 600 /dev/stdin ~/.config/card-authorization-pipeline/github-readonly.token <<< "$t"; unset t; systemctl --user restart auth-control-panel
   ```

`AUTH_GITHUB_TOKEN_FILE` points elsewhere if needed. To remove it, delete the file and restart the panel.

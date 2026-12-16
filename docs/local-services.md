# Local services and control panel

The development stack runs as systemd **user** services in WSL, so no terminal has to stay open: they start when WSL boots, restart after a crash, and can be restarted from a small local control panel.

| Unit | What it runs | Address |
|---|---|---|
| `auth-airflow.service` | `airflow standalone` (UI, API, scheduler, triggerer) | http://127.0.0.1:8080 |
| `auth-ingestion-api.service` | `uvicorn ingestion_api:app` | http://127.0.0.1:8000/docs |
| `auth-dbt-docs.service` | `dbt docs generate` on start, then `dbt docs serve` | http://127.0.0.1:8081 |
| `auth-mailpit.service` | Mailpit test inbox (SMTP on 127.0.0.1:1025) | http://127.0.0.1:8025 |
| `auth-control-panel.service` | `uvicorn control_panel.app:app` | http://127.0.0.1:8090 |
| `card-authorization-pipeline.target` | Groups the five units; the only unit that is enabled | |

Every service binds to the IPv4 loopback, which WSL mirrored networking shares with the Windows browser. They share one environment file, `~/.config/card-authorization-pipeline/pipeline.env`, created from [`ops/pipeline.env.example`](../ops/pipeline.env.example). It holds no passwords: PostgreSQL reads `~/.pgpass`, and the ingestion API reads the password file that Airflow's simple auth manager generates.

User units, rather than system units, keep everything in the owner's account: the panel restarts them with `systemctl --user` and needs no `sudo`.

## Control panel

The panel is a FastAPI app with one static page, the same stack as the ingestion API, so it adds no dependency and runs in the API's virtual environment. It shows:

- **Portfolio links**: GitHub repository, Airflow, dbt docs and lineage, Mailpit, the API docs, and the two Tableau workbooks. Each Tableau tile (Daily report and Pipeline health) shows when the Hyper extract was last rebuilt and, on a click, opens its workbook in Tableau Desktop on Windows (`cmd.exe /c start` through WSL interop; the service PATH has no Windows folders, so the panel calls `/mnt/c/Windows/System32/cmd.exe` when `cmd.exe` is not on PATH). The workbook paths are `AUTH_TABLEAU_WORKBOOK` (default `tableau/card-authorizations-daily-themes.twb`) and `AUTH_TABLEAU_HEALTH_WORKBOOK` (default `tableau/card-authorizations-health.twb`), and the extract is `AUTH_TABLEAU_EXTRACT`. Set `AUTH_TABLEAU_URL` instead when the workbooks are published to a Tableau server: the tiles then become links.
- **Services**: how many units are running, then the state, port, uptime, and restart count of each unit, with Restart and Logs buttons and Restart all.
- **Send a daily batch**: generates one day with any generator scenario and posts it to the ingestion API, the same path as a real arrival. Scenarios come in three groups: operational (`normal`, `low_volume`, `high_declines`), invalid records that honor the contract and are quarantined in Silver (`zero_amount`, `duplicate_key`, `unknown_code`, `status_mismatch`), and broken files that the contract refuses (`extra_column`, `null_values`, `wrong_type`, `invalid_batch_key`). The panel shows where each one should be caught. *Delivery* can also be *straight to landing*: the file is written to the landing directory as if it had arrived by another channel, and Airflow is triggered directly, so a broken file reaches `load_bronze`, which refuses it with an audit row and a rejected-load email. Holidays come from the dbt `holidays` seed, so a replayed day matches the file already landed. A different file for a landed day is refused unless *replace the landed file* is ticked; the old file then moves to `landing-replaced/` and the day reloads.
- **Decline-rate rule**: the versions in `dbt/seeds/alert_rules.csv` and the one in effect on the latest landed day. *Add version* closes the open version the day before the new one starts and appends the new one; it refuses a start on or before the latest landed day, so published days keep their rule. The change takes effect after `dbt seed` or the next build, and should be committed through a pull request.
- **Trace a batch** (http://127.0.0.1:8090/trace, linked from the header and from each date in *Latest batches*): one day from its manifest to Gold, read only. The journey of its latest load (rows, authorizations, and requested amount per layer, compared with the layer before it, as in [reconciliation](reconciliation.md)), the timeline of loads and decisions (quality, review, publication, reconciliation checkpoints), its rows in Bronze, Silver, quarantine, and Gold, 50 at a time with column types, the lineage of any column (click its header: followed up the dbt graph by column name, with the SQL of the model that computes it), and the tests of the latest `dbt build` or `dbt test` (`dbt/target/run_results.json`; the dbt docs service writes to `dbt/target-docs/`, so it never replaces those results). Table names come from a fixed list; the session is read only.
- **Release, live** (http://127.0.0.1:8090/release, linked from the header): one change followed from its pull request into `develop` to production, refreshing on its own, for demos of the CD flow. Nine stages light up in turn: pull request, CI checks, merge into `develop`, development deployment, promotion pull request, the owner's approval (the merge into `main`), production deployment, release tag, and the deletion of the branch. Above them, the commit each environment runs (and the production release); below, the steps of the latest deployment of each environment with their durations and log lines, and a feed of everything that changed while the page was open. See [the Release page](release-page.md) for its sources and the read-only GitHub token it needs.
- **Deployments**: the latest deployments of development (`audit.deployments`): commit, deploy or rollback, status, migrations applied, and a link to the workflow run. A failure that a later deployment fixed stays listed as *failed, then fixed* (muted, with the cause and the fix in its tooltip).
- **How it works** (http://127.0.0.1:8090/diagram, linked from the header and the portfolio links): a static explainer page for demos. It shows the end-to-end flow of one batch with a step-by-step story mode (arrow keys work), the Airflow tasks of a run, the load-quality and business-anomaly rules, dbt in plain terms (sources, seeds, models, tests, tags, macros, and the two `dbt build` calls), an interactive model-level lineage built from every `ref()` and `source()`, and the Git flow from a `claude/...` branch to `main`. It reads nothing from the database; when a model or a DAG task changes, update the lists in `control_panel/static/diagram.html`.
- **Latest batches**: a read-only query (`default_transaction_read_only=on`) on the audit tables of `autorizacoes_dev`, with the latest day's volume (change in green or red) and decline rate as indicators and two trend charts: authorizations per day, and the decline rate per day against the threshold in effect.

The page uses one visual language: blue for data and healthy services, orange for actions and alerts. The panel, the ingestion API docs, and the dbt docs share a blue-and-orange favicon. dbt rewrites its page in `dbt/target-docs/` every time `dbt docs serve` starts, so the unit runs [`ops/dbt-docs-favicon.sh`](../ops/dbt-docs-favicon.sh) right after it to point the page's (broken) icon link at ours. Airflow and Mailpit keep their own icons: changing them would mean patching installed packages, which an upgrade would undo. In the panel, every service and link has a matching icon instead.

### Development only

The panel refuses every write action unless `AUTH_DB_NAME` is `autorizacoes_dev` and `AUTH_PIPELINE_CONN_ID` is `authorization_pipeline_dev`, the connection the DAG uses. It never writes to PostgreSQL itself: a batch it sends reaches the database only through the DAG. It never connects to `autorizacoes_prod` or any other database. Production has its own services (`card-authorization-pipeline-prod.target`); see [local production environment](production.md). The deployment runner is a separate user service, `auth-actions-runner`, outside both targets; see [continuous deployment](deployment.md).

The panel has no login, like the other local tools. It listens on 127.0.0.1 only, refuses requests whose `Host` is not `127.0.0.1` or `localhost`, and requires an `X-Control-Panel` header on every write, which a page on another site cannot send without a CORS preflight that the panel never answers.

## Installation (WSL, once)

### 1. Turn on systemd

```bash
cat /etc/wsl.conf
```

If it does not contain `systemd=true` under `[boot]`, add it:

```bash
printf '\n[boot]\nsystemd=true\n' | sudo tee -a /etc/wsl.conf
```

Then, in **PowerShell**, restart WSL and open Ubuntu again:

```powershell
wsl --shutdown
```

Check that systemd is PID 1: `ps -p 1 -o comm=` prints `systemd`.

### 2. Stop the terminals

Press Ctrl+C in the terminals running `airflow standalone`, `dbt docs serve`, Mailpit, and the ingestion API (also the PowerShell one, if the API runs on Windows): the services use the same ports.

### 3. Install the services

```bash
cd /mnt/c/Projetos/Pipeline
bash ops/install.sh
```

The script checks systemd, Mailpit, and the Airflow and dbt environments; creates `~/.venvs/pipeline-api` if it is missing and installs `requirements.txt` into it; writes the environment file and the units; enables the target; turns on *linger* (asks for the `sudo` password once), so the user services start when WSL boots without a login; and starts everything. Run it again after pulling changes to the units: it re-renders them and restarts the stack.

Open http://127.0.0.1:8090.

### 4. Keep WSL running in the background (optional)

WSL stops an idle distribution after a few seconds without a terminal, and the services stop with it. To keep it running, create `%UserProfile%\.wslconfig` on Windows with:

```ini
[general]
instanceIdleTimeout=-1

[wsl2]
vmIdleTimeout=-1
```

To start WSL, and with it the services, when you log on to Windows, run once in PowerShell (replace `Ubuntu` with the name `wsl -l -v` shows):

```powershell
$action = New-ScheduledTaskAction -Execute 'wsl.exe' -Argument '-d Ubuntu --exec /bin/true'
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
Register-ScheduledTask -TaskName 'Card authorization pipeline WSL' -Action $action -Trigger $trigger
```

## Everyday commands

```bash
systemctl --user status card-authorization-pipeline.target   # overview
systemctl --user restart auth-airflow.service                # one service
systemctl --user restart card-authorization-pipeline.target  # everything
journalctl --user -u auth-airflow.service -f                 # follow the logs
systemctl --user stop card-authorization-pipeline.target     # stop everything
```

Change a setting in `~/.config/card-authorization-pipeline/pipeline.env`, then restart the affected service.

## Removal

The panel and the services are a removable add-on: the pipeline does not import `control_panel/` or `ops/`.

```bash
bash ops/uninstall.sh --purge
```

This stops and removes the units and the environment file. It leaves the virtual environments, Airflow's data, and PostgreSQL untouched. Then delete `control_panel/`, `ops/`, `test_control_panel.py`, and this page in a pull request.

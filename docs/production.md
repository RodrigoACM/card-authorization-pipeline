# Local production environment

Production is a second copy of the pipeline that runs the code of `main` against `autorizacoes_prod`. Development keeps running `develop` against `autorizacoes_dev`. The two run side by side on the same machine and share nothing but PostgreSQL's server and the Mailpit test inbox.

| Piece | Development | Production |
|---|---|---|
| Code | `C:\Projetos\Pipeline` (any branch, usually `develop`) | `C:\Projetos\Pipeline-prod`, a clone of `main` that is never edited |
| Database | `autorizacoes_dev` | `autorizacoes_prod` |
| Airflow | http://127.0.0.1:8080, `~/.local/share/autorizacoes-airflow` | http://127.0.0.1:8180, `~/.local/share/autorizacoes-airflow-prod` |
| Airflow connection | `authorization_pipeline_dev` | `authorization_pipeline_prod` |
| Ingestion API | http://127.0.0.1:8000 | http://127.0.0.1:8100 |
| Landing directory | `Pipeline\landing` | `Pipeline-prod\landing` |
| dbt target | `pipeline` (from the DAG) or `dev` | `pipeline` (from the DAG) or `prod` |
| Tableau extract | `Pipeline\tableau\data\card_authorizations.hyper` | `Pipeline-prod\tableau\data\card_authorizations.hyper` |
| Services | `card-authorization-pipeline.target` | `card-authorization-pipeline-prod.target` |
| Environment file | `~/.config/card-authorization-pipeline/pipeline.env` | `~/.config/card-authorization-pipeline/prod.env` |
| Email subject | `[Card authorizations] ...` | `[Card authorizations · prod] ...` |
| Control panel and dbt docs | Yes | No: the panel only acts on development |

A second Airflow is needed, not a second connection in the same one: a DAG run ID is the batch ID plus its content hash, so the same file sent to production through the development Airflow would be taken for a replay and never run.

## Why the extract keeps its name

The production extract has the same file name, the same `Extract` schema, and the same columns as the development one, because the same `tableau_extract.py` builds it from the same Gold views. To point a workbook at production, change only the folder: **Data → Edit data source → the `.hyper` file** in `Pipeline-prod\tableau\data`. Fields, formats, and colors stay.

## Commands

Everything goes through one script, in Ubuntu (WSL), with no prompts. PostgreSQL is reached as `postgres` through `~/.pgpass`.

```bash
bash /mnt/c/Projetos/Pipeline/ops/prod.sh install       # no database writes
bash /mnt/c/Projetos/Pipeline-prod/ops/prod.sh load     # writes to autorizacoes_prod, needs authorization
bash /mnt/c/Projetos/Pipeline-prod/ops/prod.sh status   # read-only
bash /mnt/c/Projetos/Pipeline-prod/ops/prod.sh update   # latest main, restart; never migrates
bash /mnt/c/Projetos/Pipeline-prod/ops/prod.sh extract  # rebuild the extract by hand
```

### install (no database writes)

1. Clones `main` into `C:\Projetos\Pipeline-prod`, or fast-forwards it. A clone with local changes stops the script.
2. Adds an `autorizacoes_prod` line to `~/.pgpass` with the `postgres` password of the `autorizacoes_dev` line, when there is none, and checks the connection.
3. Writes `prod.env` (once) and the systemd user units from `ops/systemd-prod/`, then starts the production target. The first start creates the production Airflow's metadata.
4. Creates the Airflow connection `authorization_pipeline_prod`, unpauses `authorization_batch_bronze`, and leaves `authorization_arrival_check` paused: the demo dates do not follow the real clock, so it would report every day as missing.

### load (writes to autorizacoes_prod)

Runs in the background (about one hour) and logs to `Pipeline-prod\generated-data\prod-load.log`. It replays the same files development published, from `Pipeline\landing`, so production ends up equal to development:

| Step | What it does | Time |
|---|---|---|
| 1 | `migrate.py`: migrations 001 to 006 (`--expect-database autorizacoes_prod`). | Seconds |
| 2 | `initial_load.py`: lands the 365 files of 2026 unchanged and loads them into Bronze with the audited Bronze load (DAG ID `initial_load`). | About 10 min |
| 3 | `dbt build --exclude tag:gold --target prod`: seeds and Silver. | 1–2 min |
| 4 | `backfill_quality.py --apply`: records the quality decision of each 2026 load. | Seconds |
| 5 | `dbt build --select tag:gold --target prod`: Gold, report views, health views, and the `tableau_reader` grants. | 1–2 min |
| 6 | `replay_batches.py`: sends 2027-01-01 to 2027-01-30 through the production API, one day at a time, waiting for each DAG run (about 85 s each). The last run rebuilds the extract. | About 45 min |
| Checks | Quality outcomes, published days, report context, and a day-by-day comparison of Gold totals with `autorizacoes_dev`. | Seconds |

Steps 2 to 5 are how the 2026 history reached development (runbook steps Q5, Q6, and G3). One DAG run per day would take about 9 hours, and runs in parallel are not equivalent: the volume check compares each day with the days published before it, and dbt runs one at a time behind a lock.

The load stops at the first error. Running it again continues: applied migrations, days already in Bronze with the same content, recorded decisions, and successful DAG runs are skipped.

## Reprocessing days

`bash /mnt/c/Projetos/Pipeline-prod/ops/reprocess.sh prod 2026-11-27 [2026-11-30]` reruns days already landed in production, in order, one DAG run at a time (`reprocess.py`, run IDs `<batch_id>__backfill-<UTC time>`). Each run reloads the landed file and republishes the day; its decline alert stays on the report and in `audit.batch_publications` as `suppressed` (`is_backfill`), without an email. It writes to `autorizacoes_prod`, so it is run by the owner. `ops/reprocess.sh dev ...` does the same in development.

## Releases

A release to production is the promotion pull request from `develop` to `main`. Its merge deploys production by itself, migrations included, after a database backup: see [continuous deployment](deployment.md). Each one becomes a GitHub release with a semantic version (`vX.Y.Z`) to roll back to: see [releases and rollback](rollback.md). `prod.sh update` remains for updating by hand; it lists pending migrations and never applies them.

## Stop or remove

```bash
systemctl --user stop card-authorization-pipeline-prod.target       # stop until the next start
systemctl --user disable card-authorization-pipeline-prod.target    # do not start with WSL
```

Removing production entirely: disable the target, delete the three `auth-prod-*` / `*-prod.target` units from `~/.config/systemd/user`, `prod.env`, `~/.local/share/autorizacoes-airflow-prod`, and `C:\Projetos\Pipeline-prod`. The database is dropped only by the owner.

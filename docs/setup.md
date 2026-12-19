# Setup

How to run the development stack from a fresh clone. The project targets one Windows machine with WSL 2 (see [ADR 0001](adr/0001-local-infrastructure.md)): PostgreSQL and Tableau Desktop on Windows, everything else in Ubuntu under WSL. The generator, the ingestion API, and the unit tests also run on their own on any machine with Python 3.12 or later.

All data is synthetic. Credentials stay in local files outside the repository.

## Prerequisites

| Tool | Version used | Notes |
|---|---|---|
| WSL 2 with Ubuntu | 24.04 or later | systemd on (`[boot] systemd=true` in `/etc/wsl.conf`); mirrored networking, so the Windows browser reaches `127.0.0.1` in WSL |
| PostgreSQL | 16 or later | Databases `autorizacoes_dev` and, for production, `autorizacoes_prod` |
| Python | 3.14 for Airflow and the API, 3.13 for dbt | dbt 1.11 does not import on Python 3.14 |
| [uv](https://docs.astral.sh/uv/) | any | Creates the dbt environment on Python 3.13 |
| Apache Airflow | 3.4 | 3.1 or later is required by the low-volume review (human-in-the-loop operator) |
| [Mailpit](https://mailpit.axllent.org/) | any | Local SMTP capture inbox for the pipeline's emails |
| `postgresql-client` | any | `psql`, for checks |
| Tableau Desktop | 2026.x | Optional: opens the Hyper extract |

## 1. Credentials

libpq, dbt, and the scripts read the PostgreSQL password from `~/.pgpass`, so no command asks for it:

```bash
printf '127.0.0.1:5432:autorizacoes_dev:postgres:%s\n' '<password>' >> ~/.pgpass
chmod 600 ~/.pgpass
```

## 2. Virtual environments

```bash
# Airflow (Python 3.14), with psycopg for the DAG and the Hyper API for the extract
python3 -m venv ~/.venvs/airflow
~/.venvs/airflow/bin/pip install "apache-airflow==3.4.0" "psycopg[binary]==3.3.10"

# dbt (Python 3.13), kept apart because its dependencies conflict with Airflow's
uv venv --python 3.13 ~/.venvs/dbt
uv pip install --python ~/.venvs/dbt/bin/python -r requirements-dbt.txt
```

`ops/install.sh` creates the third environment, `~/.venvs/pipeline-api`, for the ingestion API and the control panel.

## 3. Database

Apply the migrations. `migrate.py` refuses to run unless the connected database is the one named in `--expect-database`, and records each migration in `public.schema_migrations`:

```bash
~/.venvs/airflow/bin/python migrate.py \
  --database-url "postgresql://postgres@127.0.0.1:5432/autorizacoes_dev" \
  --expect-database autorizacoes_dev
```

Create the Airflow connection the DAGs use. The `generic` type is enough: the DAG connects with psycopg and needs no Postgres provider.

```bash
export AIRFLOW_HOME="$HOME/.local/share/autorizacoes-airflow"
~/.venvs/airflow/bin/airflow connections add authorization_pipeline_dev \
  --conn-type generic --conn-host 127.0.0.1 --conn-port 5432 \
  --conn-schema autorizacoes_dev --conn-login postgres \
  --conn-password "$(awk -F: '$3=="autorizacoes_dev" && $4=="postgres" {print $5}' ~/.pgpass)"
```

## 4. Services

```bash
bash ops/install.sh
```

The script renders the systemd user units for this clone, writes `~/.config/card-authorization-pipeline/pipeline.env` (paths and ports only), enables linger so the stack starts with WSL, and starts Airflow (8080), the ingestion API (8000), dbt docs (8081), Mailpit (8025), and the control panel (8090). See [local services and control panel](local-services.md).

## 5. Load the history

The 2026 history goes straight into Bronze with the same audited load the DAG uses, then one dbt build publishes it. One DAG run per day would take hours, because the volume check needs each day to run after the days before it.

```bash
holidays=$(awk -F, 'NR>1 {printf " --holiday %s", $1}' dbt/seeds/holidays.csv)
~/.venvs/airflow/bin/python generator.py --start 2026-01-01 --end 2026-12-31 $holidays --output generated-data/history
~/.venvs/airflow/bin/python initial_load.py --source generated-data/history --landing landing \
  --start 2026-01-01 --end 2026-12-31 \
  --database-url "postgresql://postgres@127.0.0.1:5432/autorizacoes_dev" \
  --expect-database autorizacoes_dev --apply
~/.venvs/dbt/bin/dbt build --exclude tag:gold --project-dir dbt --profiles-dir dbt
~/.venvs/airflow/bin/python backfill_quality.py \
  --database-url "postgresql://postgres@127.0.0.1:5432/autorizacoes_dev" \
  --expect-database autorizacoes_dev --apply
~/.venvs/dbt/bin/dbt build --select tag:gold --project-dir dbt --profiles-dir dbt
bash ops/tableau-extract.sh
```

From then on, each day arrives as a batch: through the control panel's *Send a daily batch*, or with the generator and `curl`, as in the [README](../README.md#quick-start).

## 6. Check

- The control panel at http://127.0.0.1:8090 shows every service running and the latest batches.
- Airflow at http://127.0.0.1:8080 lists `authorization_batch_bronze` and `authorization_arrival_check` without import errors.
- `psql -h 127.0.0.1 -U postgres -d autorizacoes_dev -c "SELECT outcome, count(*) FROM audit.batch_quality_results GROUP BY 1"` shows 365 accepted decisions.

## Next

- [Local production environment](production.md): a second stack on `autorizacoes_prod`, side by side.
- [Continuous deployment](deployment.md): a self-hosted runner that deploys every merge.
- [Tableau dashboards](tableau.md): the two workbooks over the extract.

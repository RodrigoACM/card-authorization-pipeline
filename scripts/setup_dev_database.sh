#!/usr/bin/env bash
# Prepare autorizacoes_dev for the pipeline, in Ubuntu (WSL):
#   1. apply sql/migrations through migrate.py, which refuses any other database;
#   2. create or replace the Airflow connection authorization_pipeline_dev.
# The DAG connects with psycopg and reads only host, port, schema, login and
# password, so the generic connection type works without the Postgres provider.
# The PostgreSQL user and password are read from the terminal and never stored
# in this repository. Nothing is loaded into the tables.
set -euo pipefail

REPOSITORY="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/.local/share/autorizacoes-airflow}"
AIRFLOW_VENV="${AIRFLOW_VENV:-$HOME/.venvs/airflow}"
DATABASE="autorizacoes_dev"
CONN_ID="authorization_pipeline_dev"

read -rp "PostgreSQL user: " PGUSER
read -rsp "PostgreSQL password: " PGPASSWORD
echo
export PGUSER PGPASSWORD
trap 'unset PGPASSWORD' EXIT

"$AIRFLOW_VENV/bin/python" "$REPOSITORY/migrate.py" \
    --database-url "postgresql://127.0.0.1:5432/$DATABASE" \
    --expect-database "$DATABASE"

"$AIRFLOW_VENV/bin/airflow" connections delete "$CONN_ID" >/dev/null 2>&1 || true
"$AIRFLOW_VENV/bin/airflow" connections add "$CONN_ID" \
    --conn-type generic --conn-host 127.0.0.1 --conn-port 5432 \
    --conn-schema "$DATABASE" --conn-login "$PGUSER" --conn-password "$PGPASSWORD" >/dev/null
echo "Airflow connection $CONN_ID points at $DATABASE."

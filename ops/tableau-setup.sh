#!/usr/bin/env bash
# Prepare autorizacoes_dev for Tableau Desktop, without prompts.
#
#   bash ops/tableau-setup.sh
#
# 1. Applies the pending migrations (006 creates the read-only tableau_reader).
# 2. Gives tableau_reader a random password and stores it in ~/.pgpass,
#    unless the password already stored there works.
# 3. Rebuilds Gold with dbt (tag:gold), which grants tableau_reader SELECT on
#    the Gold tables, the report views, and the pipeline-health views.
# 4. Checks, as tableau_reader, that Gold is readable and Silver is not.
#
# Safe to run again. It only touches autorizacoes_dev, connects as postgres
# through ~/.pgpass, and never asks for a password. Run it while no batch is
# running in Airflow.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DB=autorizacoes_dev
HOST="${AUTH_DB_HOST:-127.0.0.1}"
PORT="${AUTH_DB_PORT:-5432}"
ADMIN_USER="${AUTH_DB_USER:-postgres}"
READER=tableau_reader
PGPASS="$HOME/.pgpass"
PYTHON_BIN="${AUTH_PYTHON_BIN:-$HOME/.venvs/airflow/bin/python}"
DBT_BIN="${AUTH_DBT_BIN:-$HOME/.venvs/dbt/bin/dbt}"

fail() { echo "ERROR: $*" >&2; exit 1; }
step() { printf '\n== %s\n' "$*"; }
admin_psql() { psql -X -w -q -P pager=off -v ON_ERROR_STOP=1 -h "$HOST" -p "$PORT" -U "$ADMIN_USER" -d "$DB" "$@"; }
reader_psql() { psql -X -w -P pager=off -v ON_ERROR_STOP=1 -h "$HOST" -p "$PORT" -U "$READER" -d "$DB" "$@"; }

command -v psql >/dev/null || fail "psql is not installed (docs/dev-activation-runbook.md, step 0)."
[[ -x "$PYTHON_BIN" ]] || fail "Python not found at $PYTHON_BIN (set AUTH_PYTHON_BIN)."
[[ -x "$DBT_BIN" ]] || fail "dbt not found at $DBT_BIN (set AUTH_DBT_BIN)."

step "Connection to $DB as $ADMIN_USER"
admin_psql -At -c "SELECT current_database()" >/dev/null \
  || fail "cannot connect as $ADMIN_USER without a prompt. Check the $ADMIN_USER line in $PGPASS."
echo "OK"

step "Migrations"
"$PYTHON_BIN" "$REPO_DIR/migrate.py" \
  --database-url "postgresql://$ADMIN_USER@$HOST:$PORT/$DB" --expect-database "$DB"
[[ "$(admin_psql -At -c "SELECT count(*) FROM pg_roles WHERE rolname = '$READER'")" == 1 ]] \
  || fail "role $READER was not created."

step "Password of $READER"
touch "$PGPASS"
chmod 600 "$PGPASS"
PGPASS_PREFIX="$HOST:$PORT:$DB:$READER:"
if grep -q "^$PGPASS_PREFIX" "$PGPASS" && reader_psql -At -c "SELECT 1" >/dev/null 2>&1; then
  echo "The password stored in $PGPASS works. Kept."
else
  PASSWORD="$("$PYTHON_BIN" -c 'import secrets; print(secrets.token_hex(16))')"
  # Sent on stdin, so it never appears in the process list or shell history.
  admin_psql <<SQL
\set password '$PASSWORD'
ALTER ROLE $READER PASSWORD :'password';
SQL
  grep -v "^$PGPASS_PREFIX" "$PGPASS" > "$PGPASS.tmp" || true
  echo "$PGPASS_PREFIX$PASSWORD" >> "$PGPASS.tmp"
  mv "$PGPASS.tmp" "$PGPASS"
  chmod 600 "$PGPASS"
  reader_psql -At -c "SELECT 1" >/dev/null || fail "the new password does not work."
  echo "New password set and stored in $PGPASS."
fi

step "dbt build --select tag:gold"
"$DBT_BIN" build --select tag:gold \
  --project-dir "$REPO_DIR/dbt" --profiles-dir "$REPO_DIR/dbt" | tail -n 3

step "Check as $READER"
reader_psql -c "SELECT reference_date, report_title FROM rpt_report_context" \
  -c "SELECT status_group, pipeline_status, count(*) AS days FROM rpt_pipeline_days GROUP BY 1, 2 ORDER BY 1, 2"
if reader_psql -c "SELECT 1 FROM silver.authorizations LIMIT 1" >/dev/null 2>&1; then
  fail "$READER can read silver. It should only read gold."
fi
echo "OK: $READER reads gold and is refused on silver, as expected."

step "Tableau connection"
cat <<EOF
Server:   $HOST
Port:     $PORT
Database: $DB
Username: $READER
Password: $(grep "^$PGPASS_PREFIX" "$PGPASS" | cut -d: -f5-)

The password stays in $PGPASS. To see it again:
  grep $READER ~/.pgpass | cut -d: -f5-
Next: build the dashboards with docs/tableau.md, "Connecting Tableau Desktop".
EOF

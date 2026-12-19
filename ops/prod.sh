#!/usr/bin/env bash
# Local production environment: autorizacoes_prod, run by the code of main.
#
#   bash ops/prod.sh install   # clone main, start the production Airflow and API, create the connection
#   bash ops/prod.sh load      # migrations + 2026 history + January 2027 (runs in the background)
#   bash ops/prod.sh status    # services, load progress, and what autorizacoes_prod holds
#   bash ops/prod.sh update    # by hand: latest main and restart, no migrations (the CD does this after each merge)
#   bash ops/prod.sh extract   # rebuild the production Tableau extract by hand
#
# Production lives next to development and never shares its state:
#   code      /mnt/c/Projetos/Pipeline-prod (a clone of main; development stays on develop)
#   Airflow   http://127.0.0.1:8180, metadata in ~/.local/share/autorizacoes-airflow-prod
#   API       http://127.0.0.1:8100, landing in Pipeline-prod/landing
#   database  autorizacoes_prod, through the connection authorization_pipeline_prod
#   Tableau   Pipeline-prod/tableau/data/card_authorizations.hyper (same name and schema as dev)
# Mailpit (8025) is shared; production subjects say "prod".
#
# No prompts. PostgreSQL is reached as postgres through ~/.pgpass. install writes
# nothing to PostgreSQL; load does, and only to autorizacoes_prod. See
# docs/production.md.
set -euo pipefail

SELF="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
THIS_REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEV_DIR="${AUTH_DEV_DIR:-/mnt/c/Projetos/Pipeline}"
PROD_DIR="${AUTH_PROD_DIR:-/mnt/c/Projetos/Pipeline-prod}"
CONFIG_DIR="$HOME/.config/card-authorization-pipeline"
PROD_ENV="$CONFIG_DIR/prod.env"
UNIT_DIR="$HOME/.config/systemd/user"
TARGET=card-authorization-pipeline-prod.target
DB=autorizacoes_prod
DEV_DB=autorizacoes_dev
CONN_ID=authorization_pipeline_prod
HOST=127.0.0.1
PORT=5432
ADMIN_USER=postgres
PGPASS="$HOME/.pgpass"
AIRFLOW_BIN="$HOME/.venvs/airflow/bin/airflow"
AIRFLOW_PY="$HOME/.venvs/airflow/bin/python"
API_PY="$HOME/.venvs/pipeline-api/bin/python"
DBT_BIN="$HOME/.venvs/dbt/bin/dbt"
HISTORY_START=2026-01-01
HISTORY_END=2026-12-31
DEMO_START=2027-01-01
DEMO_END=2027-01-30
LOG_DIR="$PROD_DIR/generated-data"
LOAD_LOG="$LOG_DIR/prod-load.log"

fail() { echo "ERROR: $*" >&2; exit 1; }
step() { printf '\n== %s\n' "$*"; }
psql_db() { local db="$1"; shift; psql -X -w -q -P pager=off -v ON_ERROR_STOP=1 -h "$HOST" -p "$PORT" -U "$ADMIN_USER" -d "$db" "$@"; }
prod_env() { set -a; source "$PROD_ENV"; set +a; }

require_tools() {
  command -v psql >/dev/null || fail "psql is not installed."
  command -v git >/dev/null || fail "git is not installed."
  [[ -x "$AIRFLOW_BIN" ]] || fail "Airflow not found at $AIRFLOW_BIN."
  [[ -x "$API_PY" ]] || fail "API venv not found at $API_PY (run ops/install.sh first)."
  [[ -x "$DBT_BIN" ]] || fail "dbt not found at $DBT_BIN."
}

# The postgres password is the same for both databases on this server. When
# ~/.pgpass has a line for autorizacoes_dev (or *) but none for autorizacoes_prod,
# add one with the same password, so nothing asks for it.
ensure_pgpass() {
  touch "$PGPASS"; chmod 600 "$PGPASS"
  "$AIRFLOW_PY" - "$PGPASS" "$HOST" "$PORT" "$DB" "$DEV_DB" "$ADMIN_USER" <<'PY'
import re, sys
path, host, port, db, dev_db, user = sys.argv[1:]
text = open(path, encoding="utf-8").read()
lines = text.splitlines()
def fields(line):
    return re.split(r"(?<!\\):", line, maxsplit=4)
def matches(parts, database):
    if len(parts) != 5:
        return False
    want = (host, port, database, user)
    return all(p in ("*", w) or (w == host and p == "localhost") for p, w in zip(parts[:4], want))
if any(matches(fields(l), db) for l in lines if l and not l.startswith("#")):
    sys.exit(0)
source = next((fields(l) for l in lines if l and not l.startswith("#") and matches(fields(l), dev_db)), None)
if source is None:
    sys.exit(f"No {user} line for {db} or {dev_db} in {path}.")
with open(path, "a", encoding="utf-8") as f:
    if text and not text.endswith("\n"):
        f.write("\n")
    f.write(f"{host}:{port}:{db}:{user}:{source[4]}\n")
print(f"Added a {db} line to {path} with the {user} password of {dev_db}.")
PY
  psql_db "$DB" -At -c "SELECT 1" >/dev/null \
    || fail "cannot connect to $DB as $ADMIN_USER without a prompt. Check $PGPASS."
}

pgpass_password() {
  "$AIRFLOW_PY" - "$PGPASS" "$HOST" "$PORT" "$DB" "$ADMIN_USER" <<'PY'
import re, sys
path, host, port, db, user = sys.argv[1:]
for line in open(path, encoding="utf-8").read().splitlines():
    parts = re.split(r"(?<!\\):", line, maxsplit=4)
    if len(parts) == 5 and all(p in ("*", w) for p, w in zip(parts[:4], (host, port, db, user))):
        print(re.sub(r"\\(.)", r"\1", parts[4]), end="")
        break
PY
}

wait_for_url() {
  local url="$1" seconds="$2"
  for _ in $(seq "$seconds"); do
    curl -fsS -o /dev/null "$url" 2>/dev/null && return 0
    sleep 1
  done
  return 1
}

cmd_install() {
  require_tools
  [[ "$(ps -p 1 -o comm=)" == "systemd" ]] || fail "systemd is not running in WSL (docs/local-services.md)."

  step "Clone of main at $PROD_DIR"
  if [[ ! -d "$PROD_DIR/.git" ]]; then
    git clone --quiet --branch main "$(git -C "$DEV_DIR" remote get-url origin)" "$PROD_DIR"
  else
    git -C "$PROD_DIR" diff --quiet && git -C "$PROD_DIR" diff --cached --quiet \
      || fail "$PROD_DIR has local changes. Production only runs main as merged."
    git -C "$PROD_DIR" fetch --quiet origin main
    git -C "$PROD_DIR" checkout --quiet main
    git -C "$PROD_DIR" merge --quiet --ff-only origin/main
  fi
  echo "main at $(git -C "$PROD_DIR" log -1 --format='%h %s')"

  step "PostgreSQL credentials (~/.pgpass)"
  ensure_pgpass
  echo "OK: $DB reachable as $ADMIN_USER."

  step "Environment and services"
  mkdir -p "$CONFIG_DIR" "$UNIT_DIR"
  if [[ ! -f "$PROD_ENV" ]]; then
    sed -e "s|@PROD_DIR@|$PROD_DIR|g" -e "s|@HOME@|$HOME|g" \
      "$PROD_DIR/ops/prod.env.example" > "$PROD_ENV"
    echo "Created $PROD_ENV"
  else
    echo "Keeping existing $PROD_ENV"
  fi
  cmd_units
  systemctl --user restart "$TARGET"
  echo "Waiting for the production Airflow on 8180 (first start creates its metadata, up to 3 min) ..."
  wait_for_url http://127.0.0.1:8180/api/v2/monitor/health 240 \
    || fail "Airflow did not answer on 8180. See: journalctl --user -u auth-prod-airflow -n 50"

  step "Airflow connection $CONN_ID"
  prod_env
  local password
  password="$(pgpass_password)"
  [[ -n "$password" ]] || fail "no password for $DB in $PGPASS."
  "$AIRFLOW_BIN" connections delete "$CONN_ID" >/dev/null 2>&1 || true
  "$AIRFLOW_BIN" connections add "$CONN_ID" \
    --conn-type generic --conn-host "$HOST" --conn-port "$PORT" \
    --conn-schema "$DB" --conn-login "$ADMIN_USER" --conn-password "$password" >/dev/null
  unset password
  echo "$CONN_ID points at $DB."

  step "DAGs"
  for _ in $(seq 60); do
    "$AIRFLOW_BIN" dags list -o plain 2>/dev/null | grep -q '^authorization_batch_bronze' && break
    sleep 3
  done
  "$AIRFLOW_BIN" dags list-import-errors 2>/dev/null | grep -q authorization_ \
    && fail "the DAGs have import errors: $AIRFLOW_BIN dags list-import-errors"
  "$AIRFLOW_BIN" dags unpause authorization_batch_bronze >/dev/null
  "$AIRFLOW_BIN" dags pause authorization_arrival_check >/dev/null
  echo "authorization_batch_bronze on; authorization_arrival_check paused (the demo dates do not follow the clock)."

  wait_for_url http://127.0.0.1:8100/docs 120 \
    || fail "the production API did not answer on 8100. See: journalctl --user -u auth-prod-ingestion-api -n 50"
  step "Done. Nothing was written to PostgreSQL."
  echo "Airflow prod: http://127.0.0.1:8180 (user admin, password in ~/.local/share/autorizacoes-airflow-prod/simple_auth_manager_passwords.json.generated)"
  echo "API prod:     http://127.0.0.1:8100/docs"
  echo "Next: bash $PROD_DIR/ops/prod.sh load"
}

# Render the production units from this clone; the deployment calls it when they change.
cmd_units() {
  mkdir -p "$UNIT_DIR"
  for unit in "$PROD_DIR"/ops/systemd-prod/*; do
    sed -e "s|@PROD_DIR@|$PROD_DIR|g" "$unit" > "$UNIT_DIR/$(basename "$unit")"
  done
  systemctl --user daemon-reload
  systemctl --user enable --quiet "$TARGET"
}

cmd_load() {
  [[ "$THIS_REPO" == "$(cd "$PROD_DIR" && pwd)" ]] \
    || fail "run the production copy: bash $PROD_DIR/ops/prod.sh load"
  [[ -f "$PROD_ENV" ]] || fail "run install first."
  mkdir -p "$LOG_DIR"
  if [[ -f "$LOG_DIR/prod-load.pid" ]] && kill -0 "$(cat "$LOG_DIR/prod-load.pid")" 2>/dev/null; then
    fail "a load is already running. Follow it with: bash $SELF status"
  fi
  nohup bash "$SELF" _load >>"$LOAD_LOG" 2>&1 &
  echo $! > "$LOG_DIR/prod-load.pid"
  echo "Load started in the background (about 1 hour). You can close this terminal."
  echo "Follow it:  tail -f $LOAD_LOG"
  echo "Summary:    bash $SELF status"
}

cmd__load() {
  require_tools
  prod_env
  echo "=== $(date '+%F %T') production load from $(git -C "$PROD_DIR" log -1 --format='%h %s')"
  cd "$PROD_DIR"
  ensure_pgpass
  local url="postgresql://$ADMIN_USER@$HOST:$PORT/$DB"
  local dbt_args=(--target prod --project-dir "$PROD_DIR/dbt" --profiles-dir "$PROD_DIR/dbt")

  step "1/6 Migrations in $DB"
  "$AIRFLOW_PY" migrate.py --database-url "$url" --expect-database "$DB"

  step "2/6 History $HISTORY_START..$HISTORY_END into Bronze (same files as development)"
  "$AIRFLOW_PY" initial_load.py --source "$DEV_DIR/landing" --landing "$AUTH_LANDING_DIR" \
    --start "$HISTORY_START" --end "$HISTORY_END" --database-url "$url" --expect-database "$DB" --apply

  step "3/6 Silver (dbt build, without Gold)"
  "$DBT_BIN" build --exclude tag:gold "${dbt_args[@]}"

  step "4/6 Quality decisions for the history"
  "$AIRFLOW_PY" backfill_quality.py --database-url "$url" --expect-database "$DB" --apply

  step "5/6 Gold (dbt build, tag:gold)"
  "$DBT_BIN" build --select tag:gold "${dbt_args[@]}"
  psql_db "$DB" -c "SELECT count(*) AS days, min(reference_date), max(reference_date) FROM gold.fct_daily_authorizations;"

  step "6/6 $DEMO_START..$DEMO_END through the production API and DAG, one day at a time"
  "$API_PY" replay_batches.py --source "$DEV_DIR/landing" --start "$DEMO_START" --end "$DEMO_END" \
    --api-url http://127.0.0.1:8100

  step "Checks (read-only)"
  cmd_verify
  echo "=== $(date '+%F %T') done"
}

cmd_verify() {
  local query="SELECT reference_date, total_count, approved_count, declined_count FROM gold.fct_daily_authorizations ORDER BY 1"
  psql_db "$DB" -c "SELECT outcome, count(*) FROM audit.batch_quality_results GROUP BY 1 ORDER BY 1;"
  psql_db "$DB" -c "SELECT count(*) AS published_days, min(reference_date), max(reference_date), sum(total_count) AS authorizations FROM gold.fct_daily_authorizations;"
  psql_db "$DB" -c "SELECT reference_date, report_title FROM gold.rpt_report_context;"
  if diff <(psql_db "$DB" -At -c "$query" 2>/dev/null) <(psql_db "$DEV_DB" -At -c "$query" 2>/dev/null) >/dev/null; then
    echo "Gold matches $DEV_DB day by day (total, approved, declined)."
  else
    echo "WARNING: Gold differs from $DEV_DB. Compare: diff <(psql -At -d $DB -c \"$query\") <(psql -At -d $DEV_DB -c \"$query\")"
  fi
  local extract="${AUTH_TABLEAU_EXTRACT:-$PROD_DIR/tableau/data/card_authorizations.hyper}"
  [[ -f "$extract" ]] && echo "Tableau extract: $extract ($(date -r "$extract" '+%F %T'))" \
    || echo "Tableau extract not built yet: bash $SELF extract"
}

cmd_status() {
  systemctl --user --no-pager --plain list-dependencies "$TARGET" 2>/dev/null || echo "Production services are not installed."
  if [[ -f "$LOG_DIR/prod-load.pid" ]] && kill -0 "$(cat "$LOG_DIR/prod-load.pid")" 2>/dev/null; then
    echo; echo "Load running. Last lines of $LOAD_LOG:"; tail -n 5 "$LOAD_LOG"
  elif [[ -f "$LOAD_LOG" ]]; then
    echo; echo "Last load: $(tail -n 1 "$LOAD_LOG")"
  fi
  if psql_db "$DB" -At -c "SELECT 1 FROM information_schema.schemata WHERE schema_name = 'gold'" 2>/dev/null | grep -q 1; then
    echo; [[ -f "$PROD_ENV" ]] && prod_env; cmd_verify
  fi
}

cmd_update() {
  [[ -d "$PROD_DIR/.git" ]] || fail "run install first."
  git -C "$PROD_DIR" diff --quiet && git -C "$PROD_DIR" diff --cached --quiet \
    || fail "$PROD_DIR has local changes."
  git -C "$PROD_DIR" fetch --quiet origin main
  git -C "$PROD_DIR" merge --quiet --ff-only origin/main
  echo "main at $(git -C "$PROD_DIR" log -1 --format='%h %s')"
  systemctl --user restart "$TARGET"
  local pending
  pending="$(comm -23 <(cd "$PROD_DIR/sql/migrations" && ls *.sql | sed 's/\.sql$//' | sort) \
    <(psql_db "$DB" -At -c "SELECT version FROM public.schema_migrations" 2>/dev/null | sort))"
  if [[ -n "$pending" ]]; then
    echo "Migrations not applied to $DB (the next deployment applies them, after a backup):"
    echo "$pending"
  else
    echo "No pending migrations."
  fi
}

cmd_extract() {
  [[ -f "$PROD_ENV" ]] || fail "run install first."
  prod_env
  AUTH_DB_NAME="$DB" AUTH_TABLEAU_EXTRACT="$AUTH_TABLEAU_EXTRACT" bash "$PROD_DIR/ops/tableau-extract.sh"
}

case "${1:-}" in
  install) cmd_install ;;
  load) cmd_load ;;
  _load) cmd__load ;;
  status) cmd_status ;;
  update) cmd_update ;;
  units) cmd_units ;;
  extract) cmd_extract ;;
  *) sed -n '2,8p' "$SELF" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac

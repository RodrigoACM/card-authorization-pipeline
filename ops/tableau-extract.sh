#!/usr/bin/env bash
# Build the Tableau extract by hand, without prompts.
#
#   bash ops/tableau-extract.sh
#
# Writes tableau/data/card_authorizations.hyper (or $AUTH_TABLEAU_EXTRACT)
# from the gold views of autorizacoes_dev. The batch DAG does the same at the
# end of every run (task refresh_tableau_extract); use this script for the
# first extract or after rebuilding Gold by hand. Tableau opens the file as an
# extract and never connects to PostgreSQL.
#
# Connects as postgres through ~/.pgpass and installs tableauhyperapi into the
# Airflow environment when it is missing. Close the workbook in Tableau first:
# on Windows an open extract cannot be replaced.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DB="${AUTH_DB_NAME:-autorizacoes_dev}"
HOST="${AUTH_DB_HOST:-127.0.0.1}"
PORT="${AUTH_DB_PORT:-5432}"
USER_NAME="${AUTH_DB_USER:-postgres}"
PYTHON_BIN="${AUTH_PYTHON_BIN:-$HOME/.venvs/airflow/bin/python}"
HYPER_REQUIREMENT="$(grep -E '^tableauhyperapi==' "$REPO_DIR/requirements.txt")"

fail() { echo "ERROR: $*" >&2; exit 1; }
[[ -x "$PYTHON_BIN" ]] || fail "Python not found at $PYTHON_BIN (set AUTH_PYTHON_BIN)."

if ! "$PYTHON_BIN" -c "import tableauhyperapi" 2>/dev/null; then
  echo "Installing $HYPER_REQUIREMENT into $(dirname "$(dirname "$PYTHON_BIN")") ..."
  "$PYTHON_BIN" -m pip install --quiet "$HYPER_REQUIREMENT"
fi

cd "$REPO_DIR"
PGCONNECT_TIMEOUT=10 "$PYTHON_BIN" tableau_extract.py \
  --database-url "postgresql://$USER_NAME@$HOST:$PORT/$DB" \
  --expect-database "$DB"

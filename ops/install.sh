#!/usr/bin/env bash
# Install the pipeline's local services as systemd user units in WSL.
#
#   bash ops/install.sh            # install, enable, and start
#   bash ops/install.sh --no-start # install and enable only
#
# Safe to run again: it re-renders the units and keeps your pipeline.env.
# Undo with ops/uninstall.sh. Nothing here touches PostgreSQL.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONFIG_DIR="$HOME/.config/card-authorization-pipeline"
UNIT_DIR="$HOME/.config/systemd/user"
TARGET=card-authorization-pipeline.target
START=1
[[ "${1:-}" == "--no-start" ]] && START=0

fail() { echo "ERROR: $*" >&2; exit 1; }

# 1. systemd must be PID 1 (WSL: [boot] systemd=true in /etc/wsl.conf).
if [[ "$(ps -p 1 -o comm=)" != "systemd" ]]; then
  fail "systemd is not running in this WSL distro. See docs/local-services.md, step 1."
fi

# 2. Tools the units start.
MAILPIT_BIN="$(command -v mailpit || true)"
[[ -n "$MAILPIT_BIN" ]] || fail "mailpit is not on PATH. Install it first (docs/quality-silver.md)."
[[ -x "$HOME/.venvs/airflow/bin/airflow" ]] || fail "Airflow venv not found at ~/.venvs/airflow."
[[ -x "$HOME/.venvs/dbt/bin/dbt" ]] || fail "dbt venv not found at ~/.venvs/dbt."

# The ingestion API and the panel share ~/.venvs/pipeline-api.
if [[ ! -x "$HOME/.venvs/pipeline-api/bin/python" ]]; then
  echo "Creating ~/.venvs/pipeline-api ..."
  python3 -m venv "$HOME/.venvs/pipeline-api"
fi
"$HOME/.venvs/pipeline-api/bin/python" -m pip install --quiet -r "$REPO_DIR/requirements.txt"
# The batch DAG rebuilds the Tableau extract, so Airflow needs the Hyper API.
"$HOME/.venvs/airflow/bin/python" -m pip install --quiet "$(grep -E '^tableauhyperapi==' "$REPO_DIR/requirements.txt")"

# 3. Shared environment file, created once.
mkdir -p "$CONFIG_DIR" "$UNIT_DIR"
if [[ ! -f "$CONFIG_DIR/pipeline.env" ]]; then
  sed -e "s|@REPO_DIR@|$REPO_DIR|g" -e "s|@HOME@|$HOME|g" \
    "$REPO_DIR/ops/pipeline.env.example" > "$CONFIG_DIR/pipeline.env"
  echo "Created $CONFIG_DIR/pipeline.env"
else
  echo "Keeping existing $CONFIG_DIR/pipeline.env"
fi

# 4. Units, with this clone's path and the mailpit binary filled in.
for unit in "$REPO_DIR"/ops/systemd/*; do
  sed -e "s|@REPO_DIR@|$REPO_DIR|g" -e "s|@MAILPIT_BIN@|$MAILPIT_BIN|g" \
    "$unit" > "$UNIT_DIR/$(basename "$unit")"
done
systemctl --user daemon-reload
systemctl --user enable "$TARGET"

# 5. Start the user services when WSL boots, without opening a terminal.
if [[ "$(loginctl show-user "$USER" --property=Linger --value 2>/dev/null)" != "yes" ]]; then
  echo "Enabling linger for $USER (asks for your sudo password once) ..."
  sudo loginctl enable-linger "$USER"
fi

if (( START )); then
  busy=$(ss -ltnH 2>/dev/null | awk '{print $4}' | grep -E ':(8080|8000|8081|8025|1025|8090)$' || true)
  active=$(systemctl --user is-active "$TARGET" || true)
  if [[ -n "$busy" && "$active" != "active" ]]; then
    echo "These ports are already in use:"; echo "$busy"
    echo "Close the terminals running Airflow, dbt docs, Mailpit, or the API (Ctrl+C),"
    echo "then run: systemctl --user start $TARGET"
    exit 0
  fi
  systemctl --user restart "$TARGET"
  echo "Started. Control panel: http://127.0.0.1:8090"
fi
systemctl --user list-dependencies "$TARGET" --plain --no-pager || true

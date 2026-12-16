#!/usr/bin/env bash
# Reprocess days that already landed, as a backfill (see reprocess.py).
#
#   bash ops/reprocess.sh dev 2026-11-27
#   bash ops/reprocess.sh prod 2026-11-01 2026-11-30
#
# Runs in the clone of the environment (development or production) with that
# environment's settings; decline alerts of these days are not emailed again.
set -euo pipefail

CONFIG_DIR="$HOME/.config/card-authorization-pipeline"
case "${1:-}" in
  dev)  ENV_FILE="$CONFIG_DIR/pipeline.env"; REPO="${AUTH_DEV_DIR:-/mnt/c/Projetos/Pipeline}" ;;
  prod) ENV_FILE="$CONFIG_DIR/prod.env";     REPO="${AUTH_PROD_DIR:-/mnt/c/Projetos/Pipeline-prod}" ;;
  *) echo "usage: bash ops/reprocess.sh dev|prod <start-date> [<end-date>]" >&2; exit 2 ;;
esac
ENVIRONMENT="$1"; shift
[[ -f "$ENV_FILE" ]] || { echo "ERROR: $ENV_FILE not found (install the $ENVIRONMENT services first)." >&2; exit 1; }
set -a; source "$ENV_FILE"; set +a
cd "$REPO"
exec "$HOME/.venvs/pipeline-api/bin/python" reprocess.py "$@"

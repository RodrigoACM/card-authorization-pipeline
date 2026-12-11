#!/usr/bin/env bash
# Stop and remove the pipeline's systemd user units installed by ops/install.sh.
#
#   bash ops/uninstall.sh          # keeps ~/.config/card-authorization-pipeline
#   bash ops/uninstall.sh --purge  # also removes that folder
#
# It does not touch the virtual environments, Airflow's data, or PostgreSQL.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
UNIT_DIR="$HOME/.config/systemd/user"
TARGET=card-authorization-pipeline.target

systemctl --user disable --now "$TARGET" 2>/dev/null || true
for unit in "$REPO_DIR"/ops/systemd/*; do
  name="$(basename "$unit")"
  systemctl --user stop "$name" 2>/dev/null || true
  systemctl --user disable "$name" 2>/dev/null || true
  rm -f "$UNIT_DIR/$name"
done
systemctl --user daemon-reload
systemctl --user reset-failed 2>/dev/null || true

if [[ "${1:-}" == "--purge" ]]; then
  rm -rf "$HOME/.config/card-authorization-pipeline"
fi
echo "Removed the pipeline services. Linger stays on; turn it off with: sudo loginctl disable-linger $USER"

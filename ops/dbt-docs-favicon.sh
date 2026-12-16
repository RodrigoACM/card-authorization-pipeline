#!/usr/bin/env bash
# Give the served dbt docs page the pipeline's tab icon.
#
# `dbt docs serve` copies dbt's bundled index.html into dbt/target-docs/ (ignored by
# Git) as it starts, and that page's favicon link points at an asset missing
# from the bundle. The unit runs this script right after starting the server:
# it waits for that copy, then points the link at our icon. Any failure leaves
# the docs exactly as dbt serves them.
set -u
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET="$REPO_DIR/dbt/target-docs"
mkdir -p "$TARGET" || exit 0
marker="$(mktemp)"
trap 'rm -f "$marker"' EXIT
for _ in $(seq 1 60); do
  sleep 1
  if [[ "$TARGET/index.html" -nt "$marker" ]]; then
    sleep 1  # let the copy finish
    cp "$REPO_DIR/ops/icons/dbt-docs.svg" "$TARGET/favicon.svg" || exit 0
    sed -i -E 's#<link rel="shortcut icon" href="[^"]*"/?>#<link rel="icon" type="image/svg+xml" href="favicon.svg"/>#' \
      "$TARGET/index.html" || true
    exit 0
  fi
done
exit 0

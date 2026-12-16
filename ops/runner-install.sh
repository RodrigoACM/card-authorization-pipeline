#!/usr/bin/env bash
# Install the GitHub Actions self-hosted runner that deploys this pipeline.
#
#   bash ops/runner-install.sh <registration-token>
#
# Get the token on GitHub: Settings -> Actions -> Runners -> New self-hosted
# runner (Linux); copy only the value after --token. It is valid for one hour
# and is used once: the runner keeps its own credentials afterwards.
#
# The runner runs as a systemd user service (auth-actions-runner), as you, so it
# can restart the pipeline services and read ~/.pgpass. It carries the label
# cap-deploy, which only deploy.yml asks for; pull-request workflows run on
# GitHub's machines. Safe to run again (it re-registers with --replace).
# Remove it with: bash ops/runner-install.sh --remove <removal-token>
set -euo pipefail

VERSION=2.339.0
SHA256=f0838d46be1acab720e7d01fdb60ff7b3b5b6c763c3de9d045aadfcbbb4a1599
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUNNER_DIR="$HOME/actions-runner"
UNIT_DIR="$HOME/.config/systemd/user"
UNIT=auth-actions-runner.service

fail() { echo "ERROR: $*" >&2; exit 1; }
[[ "$(ps -p 1 -o comm=)" == "systemd" ]] || fail "systemd is not running in WSL (docs/local-services.md)."

if [[ "${1:-}" == "--remove" ]]; then
  [[ -n "${2:-}" ]] || fail "usage: bash ops/runner-install.sh --remove <removal-token>"
  systemctl --user disable --now "$UNIT" 2>/dev/null || true
  (cd "$RUNNER_DIR" && ./config.sh remove --token "$2")
  rm -f "$UNIT_DIR/$UNIT"; systemctl --user daemon-reload
  echo "Runner removed."; exit 0
fi

TOKEN="${1:-}"
[[ -n "$TOKEN" ]] || fail "usage: bash ops/runner-install.sh <registration-token>"
URL="$(git -C "$REPO_DIR" remote get-url origin | sed -e 's|\.git$||' -e 's|^git@github.com:|https://github.com/|')"
[[ "$URL" == https://github.com/* ]] || fail "unexpected origin URL: $URL"

mkdir -p "$RUNNER_DIR"
cd "$RUNNER_DIR"
if [[ ! -x ./config.sh ]] || ! grep -q "$VERSION" .runner-version 2>/dev/null; then
  echo "Downloading the runner $VERSION ..."
  curl -sSfL -o runner.tgz \
    "https://github.com/actions/runner/releases/download/v$VERSION/actions-runner-linux-x64-$VERSION.tar.gz"
  echo "$SHA256  runner.tgz" | sha256sum --check --quiet
  tar -xzf runner.tgz && rm runner.tgz
  echo "$VERSION" > .runner-version
fi

# The runner's .NET needs ICU, and config.sh refuses to start without it.
if ! /sbin/ldconfig -p | grep -q 'libicu'; then
  echo "Installing libicu, which the runner needs (asks for your sudo password) ..."
  sudo apt-get update -qq && sudo apt-get install -y -qq libicu-dev
fi
systemctl --user stop "$UNIT" 2>/dev/null || true
./config.sh --unattended --replace --url "$URL" --token "$TOKEN" \
  --name "$(hostname)-wsl" --labels cap-deploy --work _work

mkdir -p "$UNIT_DIR"
cat > "$UNIT_DIR/$UNIT" <<UNIT
[Unit]
Description=GitHub Actions runner for card-authorization-pipeline deployments
After=network-online.target

[Service]
WorkingDirectory=$RUNNER_DIR
Environment=PATH=$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin
ExecStart=$RUNNER_DIR/run.sh
Restart=always
RestartSec=15
KillMode=process
TimeoutStopSec=300

[Install]
WantedBy=default.target
UNIT
systemctl --user daemon-reload
systemctl --user enable --now "$UNIT"
sleep 5
systemctl --user --no-pager --lines=5 status "$UNIT" || true
echo
echo "Runner installed. On GitHub (Settings -> Actions -> Runners) it shows as $(hostname)-wsl, Idle."

#!/usr/bin/env bash
# Deploy webhook analytics components from this repo to the VPS.
#
# Ships webhook_logger.py + retention.py, (re)installs the retention systemd
# timer idempotently, restarts the logger service, then smoke-tests health.
#
# Usage:
#   ./webhook-analytics/deploy.sh            # deploy everything
#   VPS=user@host KEY=/path/key ./deploy.sh  # override target/key
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VPS="${VPS:-homealone@139.190.99.133}"
KEY="${KEY:-$ROOT/../homealone.pem}"
REMOTE_DIR="/home/homealone/webhook-analytics"
SSH_OPTS=(-i "$KEY" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)

if [[ ! -f "$KEY" ]]; then
  echo "error: SSH key not found: $KEY (set KEY=/path/to/key)" >&2
  exit 1
fi

ssh_run() { ssh "${SSH_OPTS[@]}" "$VPS" "$@"; }
scp_to()  { scp "${SSH_OPTS[@]}" "$1" "$VPS:$2"; }

echo "==> uploading logger + retention script"
scp_to "$ROOT/webhook_logger.py" "$REMOTE_DIR/webhook_logger.py"
scp_to "$ROOT/retention.py"      "$REMOTE_DIR/retention.py"

echo "==> installing retention systemd units"
scp_to "$ROOT/systemd/webhook-retention.service" "/tmp/webhook-retention.service"
scp_to "$ROOT/systemd/webhook-retention.timer"   "/tmp/webhook-retention.timer"
ssh_run 'sudo mv /tmp/webhook-retention.service /tmp/webhook-retention.timer /etc/systemd/system/ && sudo systemctl daemon-reload'

echo "==> enabling retention timer"
ssh_run 'sudo systemctl enable --now webhook-retention.timer'

echo "==> restarting webhook-logger"
ssh_run 'sudo systemctl restart webhook-logger.service'

echo "==> smoke tests"
ssh_run 'curl -s -o /dev/null -w "hermes health: %{http_code}\n" http://127.0.0.1:8644/health'
ssh_run 'sudo systemctl is-active webhook-logger.service webhook-retention.timer'
ssh_run 'systemctl list-timers webhook-retention.timer --no-pager | head -3'

echo "==> done"

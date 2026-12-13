#!/usr/bin/env bash
# Deploy the Rust webhook analytics proxy from this repo to the VPS.
#
# Builds a static x86_64-musl binary (Docker), ships it plus the systemd units,
# restarts webhook-logger, and smoke-tests health. The SQLite DB, schema and
# views are untouched, so existing analytics survive the switch.
#
# Usage:
#   ./webhook-analytics/deploy.sh              # build + deploy everything
#   SKIP_BUILD=1 ./webhook-analytics/deploy.sh # deploy the last built binary
#   VPS=user@host KEY=/path/key ./deploy.sh    # override target/key
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$ROOT/.." && pwd)"
VPS="${VPS:-homealone@139.190.99.133}"
KEY="${KEY:-$REPO/homealone.pem}"
REMOTE_DIR="/home/homealone/webhook-analytics"
BIN="$REPO/webhook-logger/target/x86_64-unknown-linux-musl/release/webhook-logger"
UNIT_DIR="$REPO/webhook-logger/systemd"
SSH_OPTS=(-i "$KEY" -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)

if [[ ! -f "$KEY" ]]; then
  echo "error: SSH key not found: $KEY (set KEY=/path/to/key)" >&2
  exit 1
fi

if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
  "$REPO/webhook-logger/build.sh"
fi
if [[ ! -x "$BIN" ]]; then
  echo "error: binary not found: $BIN (run build.sh first)" >&2
  exit 1
fi

ssh_run() { ssh "${SSH_OPTS[@]}" "$VPS" "$@"; }
scp_to()  { scp "${SSH_OPTS[@]}" "$1" "$VPS:$2"; }

echo "==> uploading static binary"
scp_to "$BIN" "$REMOTE_DIR/webhook-logger.new"

echo "==> installing binary + systemd units"
scp_to "$UNIT_DIR/webhook-logger.service"          "/tmp/webhook-logger.service"
scp_to "$UNIT_DIR/webhook-retention.service"       "/tmp/webhook-retention.service"
scp_to "$UNIT_DIR/webhook-retention.timer"         "/tmp/webhook-retention.timer"
scp_to "$UNIT_DIR/webhook-supabase-sync.service"   "/tmp/webhook-supabase-sync.service"
scp_to "$UNIT_DIR/webhook-supabase-sync.timer"     "/tmp/webhook-supabase-sync.timer"
ssh_run "install -m 0755 '$REMOTE_DIR/webhook-logger.new' '$REMOTE_DIR/webhook-logger' && rm -f '$REMOTE_DIR/webhook-logger.new'"
ssh_run 'sudo mv /tmp/webhook-logger.service /tmp/webhook-retention.service /tmp/webhook-retention.timer /tmp/webhook-supabase-sync.service /tmp/webhook-supabase-sync.timer /etc/systemd/system/ && sudo systemctl daemon-reload'

echo "==> uploading Supabase schema/env template (never overwrites the real env)"
scp_to "$REPO/webhook-logger/supabase/schema.sql" "$REMOTE_DIR/supabase-schema.sql"
scp_to "$REPO/webhook-logger/supabase.env.example" "$REMOTE_DIR/supabase.env.example"

echo "==> enabling retention timer (daily 03:17; now also truncates synced rows)"
ssh_run 'sudo systemctl enable --now webhook-retention.timer'

if ssh_run "test -f '$REMOTE_DIR/supabase.env'"; then
  echo "==> enabling Supabase sync timer (every 5 minutes)"
  ssh_run 'sudo systemctl enable --now webhook-supabase-sync.timer'
else
  echo "warning: $REMOTE_DIR/supabase.env not found — Supabase sync timer NOT enabled." >&2
  echo "         Create it (mode 600) from supabase.env.example, then run:" >&2
  echo "         ssh $VPS 'sudo systemctl enable --now webhook-supabase-sync.timer'" >&2
fi

echo "==> restarting webhook-logger"
ssh_run 'sudo systemctl restart webhook-logger.service'
sleep 1

echo "==> smoke tests"
ssh_run 'curl -s -o /dev/null -w "hermes health:      %{http_code}\n" http://127.0.0.1:8644/health'
ssh_run 'curl -s -o /dev/null -w "logger /health:     %{http_code}\n" http://127.0.0.1:8645/health'
ssh_run 'sudo systemctl is-active webhook-logger.service webhook-retention.timer || true'
ssh_run 'sudo systemctl is-active webhook-supabase-sync.timer || true'
ssh_run 'sudo systemctl show webhook-logger.service -p ExecStart --no-pager'
ssh_run 'sudo journalctl -u webhook-logger.service -n 5 --no-pager'

echo "==> done"

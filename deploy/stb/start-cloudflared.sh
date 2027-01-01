#!/usr/bin/env bash
# Outbound-only named Cloudflare Tunnel for Workers VPC (no public ingress).
# Install root-owned at /root/start-cloudflared.sh after backing up the
# previous launcher. Metrics listener on 127.0.0.1:20241 is used by the
# Termux watchdog as a liveness tick.
set -euo pipefail
LOG=/root/cloudflared.log
touch "$LOG"
exec /root/.cloudflared/cloudflared tunnel \
  --config /root/.cloudflared/config.yml \
  --metrics 127.0.0.1:20241 \
  run >>"$LOG" 2>&1

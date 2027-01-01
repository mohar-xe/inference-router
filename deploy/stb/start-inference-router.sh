#!/bin/sh
# Loopback STB chess model gateway launcher. Install root-owned at
# /root/start-inference-router.sh after backing up the previous launcher.
# Binds only 127.0.0.1:8082 and requires STB_GATEWAY_KEY in the environment
# (or in /root/inference-router.env, mode 0600).
set -eu

ENV_FILE=/root/inference-router.env
if [ -f "$ENV_FILE" ]; then
  set -a
  # shellcheck disable=SC1090
  . "$ENV_FILE"
  set +a
fi

if [ -z "${STB_GATEWAY_KEY:-}" ]; then
  echo "STB_GATEWAY_KEY is not set" >&2
  exit 1
fi

exec /root/inference-router/inference_router \
  -config /root/inference-router/config.yaml -reload 10s \
  >> /root/inference-router.log 2>&1

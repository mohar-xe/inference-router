#!/usr/bin/env bash
# Smoke test for the authenticated STB model gateway (through Cloudflare
# Tunnel/nginx or directly against loopback during deployment).
#
# Usage:
#   BASE_URL=https://stb-gateway.mohar7.workers.dev \
#     ACCESS_CLIENT_ID=... ACCESS_CLIENT_SECRET=... \
#     GATEWAY_KEY=<key> ./scripts/smoke-gateway.sh
#   BASE_URL=http://127.0.0.1:8082 GATEWAY_KEY=<key> ./scripts/smoke-gateway.sh
#
# ACCESS_CLIENT_ID/ACCESS_CLIENT_SECRET (or STB_ACCESS_CLIENT_ID/SECRET) are
# required when calling the workers.dev gateway through Cloudflare Access, and
# omitted for direct loopback smoke tests.
#
# Optional: SMOKE_BURST=1 to include a burst/Retry-After check (generates
# request load; use only in a controlled test window).
set -uo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8082}"
GATEWAY_KEY="${GATEWAY_KEY:-${STB_GATEWAY_KEY:-}}"
ACCESS_CLIENT_ID="${ACCESS_CLIENT_ID:-${STB_ACCESS_CLIENT_ID:-}}"
ACCESS_CLIENT_SECRET="${ACCESS_CLIENT_SECRET:-${STB_ACCESS_CLIENT_SECRET:-}}"
if [ -z "$GATEWAY_KEY" ]; then
  echo "GATEWAY_KEY (or STB_GATEWAY_KEY) is required" >&2
  exit 2
fi
ACCESS_ARGS=()
if [ -n "$ACCESS_CLIENT_ID" ] || [ -n "$ACCESS_CLIENT_SECRET" ]; then
  if [ -z "$ACCESS_CLIENT_ID" ] || [ -z "$ACCESS_CLIENT_SECRET" ]; then
    echo "both ACCESS_CLIENT_ID and ACCESS_CLIENT_SECRET are required" >&2
    exit 2
  fi
  ACCESS_ARGS=(-H "CF-Access-Client-Id: $ACCESS_CLIENT_ID" -H "CF-Access-Client-Secret: $ACCESS_CLIENT_SECRET")
fi
BASE_URL="${BASE_URL%/}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
FAIL=0

req() { # method path [data-file] [content-type] [auth]
  local method="$1" path="$2" data="${3:-}" ctype="${4:-}" auth="${5:-yes}" out
  local args=(-sS -o "$TMP/body" -D "$TMP/headers" -w '%{http_code}' -X "$method" --max-time 30)
  args+=("${ACCESS_ARGS[@]}")
  if [ "$auth" = "yes" ]; then args+=(-H "Authorization: Bearer $GATEWAY_KEY"); fi
  if [ -n "$ctype" ]; then args+=(-H "Content-Type: $ctype"); fi
  if [ -n "$data" ]; then args+=(--data-binary "@$data"); fi
  out="$(curl "${args[@]}" "$BASE_URL$path" 2>/dev/null || echo 000)"
  printf '%s' "$out"
}

check_status() { # name expected actual
  local name="$1" expected="$2" actual="$3"
  if [[ " $expected " == *" $actual "* ]]; then
    echo "PASS $name ($actual)"
  else
    echo "FAIL $name (got $actual, want $expected)" >&2
    FAIL=1
  fi
}

check_header() { # name header pattern
  local name="$1" hdr="$2" pat="$3"
  if grep -qi "^${hdr}: .*${pat}" "$TMP/headers"; then
    echo "PASS $name"
  else
    echo "FAIL $name (missing $hdr matching $pat)" >&2
    sed -n '1,20p' "$TMP/headers" >&2
    FAIL=1
  fi
}

FEN='rnbqkbnr/pppppppp/8/8/8/8/PPPPPPPP/RNBQKBNR w KQkq - 0 1'
printf '%s' "{\"fen\":\"$FEN\",\"bot\":\"rohit\",\"temperature\":1,\"seed\":42}" > "$TMP/maia.json"
printf '%s' "{\"fen\":\"$FEN\",\"skill\":5,\"movetime_ms\":300}" > "$TMP/stock.json"

# Generate a tiny 16 kHz mono WAV fixture if python3 is available.
WAV="$TMP/clip.wav"
if command -v python3 >/dev/null 2>&1; then
  python3 - "$WAV" <<'PY'
import math, struct, sys, wave
path = sys.argv[1]
sr = 16000
dur = 0.6
with wave.open(path, "wb") as w:
    w.setnchannels(1); w.setsampwidth(2); w.setframerate(sr)
    frames = b"".join(struct.pack("<h", int(1200 * math.sin(2 * math.pi * 220 * i / sr))) for i in range(int(sr * dur)))
    w.writeframes(frames)
PY
else
  printf 'RIFF' > "$WAV"
fi

# If Access is in use, a request without its service-token headers must not
# reach the gateway.
if [ "${#ACCESS_ARGS[@]}" -gt 0 ]; then
  code="$(curl -sS -o /dev/null -w '%{http_code}' --max-time 15 "$BASE_URL/v1/status" 2>/dev/null || echo 000)"
  check_status "blocked without Access token" "302 403" "$code"
fi

# Missing/wrong auth must be 401 JSON.
code="$(req GET /v1/status '' '' no)"
check_status "status without key" 401 "$code"
code="$(req GET /v1/status '' '' yes)"
check_status "status with key" 200 "$code"
check_header "status load header" "X-Stb-Load" "ok\|busy\|overloaded"
grep -q '"version"' "$TMP/body" && echo "PASS status JSON version" || { echo "FAIL status JSON" >&2; FAIL=1; }

# Disallowed paths must not be reachable through the public hostname.
for p in /dashboard/ /metrics /voice-asr/health /v1/chat/completions /v1/chess/stockfish/analyze /v1/models; do
  code="$(req GET "$p" '' '' yes)"
  check_status "blocked $p" "403 404 405" "$code"
done

# ChessASR sample WAV (curl -F builds a proper multipart upload).
code="$(curl -sS -o "$TMP/body" -D "$TMP/headers" -w '%{http_code}' --max-time 30 \
  "${ACCESS_ARGS[@]}" \
  -H "Authorization: Bearer $GATEWAY_KEY" -F "file=@$WAV;type=audio/wav" -F "language=en" \
  "$BASE_URL/v1/audio/transcriptions" 2>/dev/null || echo 000)"
check_status "ChessASR transcription" 200 "$code"
check_header "ChessASR model header" "X-Stb-Model" "chess-asr-v1"

# Maia move.
code="$(req POST /v1/chess/maia/move "$TMP/maia.json" 'application/json' yes)"
check_status "Maia move" 200 "$code"
check_header "Maia model header" "X-Stb-Model" "maia"
grep -q '"uci"' "$TMP/body" && echo "PASS Maia move JSON" || { echo "FAIL Maia JSON" >&2; FAIL=1; }

# Stockfish move.
code="$(req POST /v1/chess/stockfish/move "$TMP/stock.json" 'application/json' yes)"
check_status "Stockfish move" 200 "$code"
check_header "Stockfish model header" "X-Stb-Model" "stockfish"
grep -q '"bestmove"\|"uci"' "$TMP/body" && echo "PASS Stockfish move JSON" || { echo "FAIL Stockfish JSON" >&2; FAIL=1; }

# Oversized body must be 413 JSON (2 MiB + 1).
head -c 2097153 /dev/zero > "$TMP/big.bin"
code="$(req POST /v1/audio/transcriptions "$TMP/big.bin" 'multipart/form-data; boundary=x' yes)"
check_status "oversized body" 413 "$code"

# Method checks.
code="$(req GET /v1/audio/transcriptions '' '' yes)"
check_status "GET audio rejected" 405 "$code"

if [ "${SMOKE_BURST:-0}" = "1" ]; then
  echo "Running controlled burst check (concurrent /v1/status)..."
  BURST_DIR="$TMP/burst"
  mkdir -p "$BURST_DIR"
  export BASE_URL GATEWAY_KEY ACCESS_CLIENT_ID ACCESS_CLIENT_SECRET BURST_DIR
  : > "$TMP/burst.codes"
  seq 1 180 | xargs -P 40 -n 1 bash -c '
    args=(-sS -o "$BURST_DIR/$1.b" -D "$BURST_DIR/$1.h" -w "%{http_code}\n" --max-time 20)
    args+=(-H "Authorization: Bearer $GATEWAY_KEY")
    if [ -n "$ACCESS_CLIENT_ID" ]; then
      args+=(-H "CF-Access-Client-Id: $ACCESS_CLIENT_ID" -H "CF-Access-Client-Secret: $ACCESS_CLIENT_SECRET")
    fi
    curl "${args[@]}" "$BASE_URL/v1/status" 2>/dev/null || echo 000
  ' _ >> "$TMP/burst.codes" 2>/dev/null
  sort "$TMP/burst.codes" | uniq -c | sed 's/^/  burst status /'
  if grep -qE '^(429|503|504)$' "$TMP/burst.codes"; then
    echo "PASS burst produced 429/503"
    retry_ok=0
    retry_body_ok=0
    for h in "$BURST_DIR"/*.h; do
      if grep -qE '^HTTP/[0-9.]+ (429|503|504)' "$h"; then
        if grep -qiE '^Retry-After: [0-9]+' "$h"; then retry_ok=1; fi
        if grep -q '"error"' "${h%.h}.b" 2>/dev/null && grep -q '"code"' "${h%.h}.b" 2>/dev/null; then
          retry_body_ok=1
        fi
      fi
      [ "$retry_ok" = "1" ] && [ "$retry_body_ok" = "1" ] && break
    done
    if [ "$retry_ok" = "1" ]; then echo "PASS burst Retry-After"; else echo "FAIL burst Retry-After" >&2; FAIL=1; fi
    if [ "$retry_body_ok" = "1" ]; then echo "PASS burst JSON error body"; else echo "FAIL burst JSON error body" >&2; FAIL=1; fi
  else
    echo "FAIL burst produced neither 429 nor 503" >&2
    FAIL=1
  fi
fi

if [ "$FAIL" -ne 0 ]; then
  echo "Smoke test FAILED" >&2
  exit 1
fi
echo "Smoke test PASSED"

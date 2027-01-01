# STB public ingress runbook (Workers VPC + `workers.dev` + nginx allowlist + router gateway)

Status (2027-01-01): **public gateway is live at
`https://stb-gateway.mohar7.workers.dev`, Access-protected and serving only
the fixed gateway routes through the STB loopback stack.**

- Router gateway: `127.0.0.1:8082`, bearer auth + model gateway (deployed build
  `stb-gateway-a077035`).
- ChessASR `:8093`, Maia `:8092`, Stockfish `:8091`: loopback-only; LAN
  ChessASR remains behind nginx `:8080/voice-asr/`, Mission Control behind
  `:8080/dashboard/`.
- Dedicated public allowlist listener: nginx `127.0.0.1:8095`.
- `cloudflared` `2026.12.2` (armhf, signed Cloudflare apt repo) runs as the
  outbound-only named tunnel `stb-gateway`
  (`155fea09-dbad-401d-b780-9bbfdc4a5ce5`), with metrics/readiness on
  `127.0.0.1:20241`. Installed root-only under `/root/.cloudflared/`.
- Workers VPC service `stb-model-gateway`
  (`01a2d17e-cf1d-7231-a409-87c8d8027585`) targets `http://127.0.0.1:8095`
  over that tunnel. Worker `stb-gateway` (tag
  `41cfe8035a0041cf97d50238ae4d2160`) is deployed on `workers.dev` with the
  VPC binding and a coarse Workers Rate Limiting binding.
- Cloudflare Access app **STB model gateway**
  (`0ec5cabc-bc6e-4a51-baa6-bf7dd4267c5f`) protects the Worker with a
  **Service Auth** (`non_identity`) policy for service token
  `stb-gateway-worker` (`983ba2ac-bbbf-4409-81e1-92c8430f0999`, expires
  `2028-01-01`). No browser/user login policy exists; credentials stay in the
  consumer Worker secrets and are never sent to browsers.
- Cloudflared is running and included in Termux boot + watchdog
  (backups `~/boot-backups/*.bak-20270101-134912`). The already-running
  watchdog process (pid `2415`) keeps its old in-memory loop until the
  watchdog is restarted or the STB reboots; cloudflared was started manually
  through `/root/start-cloudflared.sh` and is connected now. No reboot was
  performed.
- Chesstatic Worker BFF integration (`STB_GATEWAY_KEY` +
  `STB_ACCESS_CLIENT_ID`/`STB_ACCESS_CLIENT_SECRET` secrets and `/api/*`
  routes) is tracked separately in `chesstatic#2`; the public gateway is
  not usable by browsers without the Access service token and gateway key.

## Why `workers.dev` / Workers VPC (decision 2027-01-01)

The Cloudflare account has no zones/domains, so there is no custom hostname on
which to create a DNS tunnel route or zone-level Access/WAF application. Per
user direction, the public hostname is the workers.dev URL instead of adding a
domain. The fallback keeps the same origin hardening:

```text
Browser
  -> Chesstatic Worker /api/*  (origin checks, per-client limits, secrets)
  -> https://stb-gateway.mohar7.workers.dev
       Cloudflare Access service-auth policy (stb-gateway-worker token only)
       stb-gateway Worker: exact route allowlist + JSON errors + rate limit
       Workers VPC binding -> outbound named tunnel (no ingress/DNS route)
  -> nginx 127.0.0.1:8095 (exact path allowlist, 2 MiB cap, JSON 429/413)
  -> inference-router 127.0.0.1:8082 (bearer auth, queue, breaker, status)
  -> ChessASR 127.0.0.1:8093 / Maia 127.0.0.1:8092 / Stockfish 127.0.0.1:8091
```

- No port forwarding, no public tunnel ingress hostname, no quick
  `trycloudflare.com` tunnel.
- Zone WAF is unavailable without a zone; the edge guard is Cloudflare Access
  service auth + the Worker's `GATEWAY_RATE_LIMITER` (120 requests/60 s per
  Cloudflare location, shared key, coarse guard) + nginx/router limits. Access
  rejects unauthenticated or wrong-token requests before the Worker runs.
- Worker is the only component allowed to reach the tunnel/VPC service; the
  Worker itself has no secrets. Consumer secrets are the Access client ID,
  Access client secret, and gateway bearer key.
- Mission Control (8094), OpenVSCode (8081), SSH, ADB, general TinyASR (8090),
  router `/metrics`/`/healthz`/`/readyz`, chat routes, and `/v1/chess/stockfish/analyze`
  are never exposed.

## Files

- `config.stb.example.yaml` (repo root): loopback router config with auth,
  rate limits, queueing, health checks, breaker, and status.
- `deploy/stb/nginx-public.conf`: dedicated `127.0.0.1:8095` server block:
  exact paths `POST /v1/audio/transcriptions`, `POST /v1/chess/maia/move`,
  `POST /v1/chess/stockfish/move`, `GET /v1/status`; everything else JSON 404.
  2 MiB cap, bounded timeouts, no cache/CORS, drops untrusted forwarding
  headers, coerces request/connection limits to JSON 429 + `Retry-After`, and
  maps nginx-local 502/504 to JSON 503 + `Retry-After`.
- `deploy/stb/cloudflared-config.yml.example`: VPC-mode named-tunnel template
  (tunnel ID + credentials file only; **no ingress block**).
- `deploy/stb/start-cloudflared.sh`: launcher with `127.0.0.1:20241` metrics
  and `/root/cloudflared.log`.
- `deploy/stb/start-inference-router.sh`: router launcher reading
  `/root/inference-router.env` (`STB_GATEWAY_KEY`).
- `deploy/cloudflare/stb-gateway-worker/`: Worker config/source/README
  (`wrangler.jsonc` with `STB_GATEWAY` VPC binding + `GATEWAY_RATE_LIMITER`;
  `src/index.js` with exact route/method/body checks, safe header allowlist,
  JSON error contract, no CORS, no-store).
- `scripts/smoke-gateway.sh`: workspace/LAN smoke test; supports Access
  headers (`ACCESS_CLIENT_ID`/`ACCESS_CLIENT_SECRET` or
  `STB_ACCESS_CLIENT_ID`/`STB_ACCESS_CLIENT_SECRET`) and optional controlled
  concurrent burst check (`SMOKE_BURST=1`).

## STB loopback install (already live)

1. Build/install router (armv7 example):
   ```sh
   CGO_ENABLED=0 GOOS=linux GOARCH=arm GOARM=7 \
     go build -trimpath -ldflags "-s -w -X main.version=$(git rev-parse --short HEAD)" \
     -o inference_router ./cmd/inference_router
   ```
   Copy to `/root/inference-router/inference_router` and keep a backup.
2. Install root-only config/env/launcher:
   ```sh
   install -o root -g root -m 0600 config.stb.example.yaml /root/inference-router/config.yaml
   printf 'STB_GATEWAY_KEY=%s\n' "$(openssl rand -hex 32)" > /root/inference-router.env
   chmod 600 /root/inference-router.env
   install -o root -g root -m 0755 deploy/stb/start-inference-router.sh /root/start-inference-router.sh
   ```
3. Keep ChessASR/Maia/Stockfish bounded to `127.0.0.1` (ports 8093/8092/8091)
   and router on `127.0.0.1:8082`.
4. Install `deploy/stb/nginx-public.conf` as
   `/etc/nginx/sites-available/stb-gateway-public`, symlink into
   `sites-enabled`, then `nginx -t && nginx -s reload`. Verify
   `127.0.0.1:8095` only. Back up the previous file first; the 2027-01-01
   JSON-429 update backup is
   `/etc/nginx/sites-available/stb-gateway-public.bak-20270101-135229`.
5. Add router (`8082`) to boot/watchdog and verify with `sh -n`/`bash -n`.
   Backups for the router change are `~/boot-backups/*.bak-20270101-132606`.

## Cloudflare Tunnel + Workers VPC + Worker + Access (already live)

1. **Install cloudflared armhf** from the signed Cloudflare apt repository
   (`https://pkg.cloudflare.com`), verify `cloudflared --version` is
   `2026.12.2`, and install the binary root-only under
   `/root/.cloudflared/cloudflared` (directory `0700`).
2. **Create a locally-managed named tunnel** `stb-gateway` (Cloudflare
   dashboard/API or `cloudflared tunnel create`). Install its credentials JSON
   as `/root/.cloudflared/<tunnel-id>.json` (`0600`) and config from the
   template as `/root/.cloudflared/config.yml` (`0600`). There is **no ingress
   block and no DNS route**: this tunnel is only a Workers VPC origin.
3. **Create the VPC service** (already created once):
   ```sh
   npx wrangler vpc service create stb-model-gateway \
     --type http --tunnel-id 155fea09-dbad-401d-b780-9bbfdc4a5ce5 \
     --ipv4 127.0.0.1 --http-port 8095
   ```
   Wrangler must be logged in to account `36bf53432d522ba8485d965bafa566da`
   (or `CLOUDFLARE_API_TOKEN` set). The returned service ID goes in
   `deploy/cloudflare/stb-gateway-worker/wrangler.jsonc` as `service_id`.
4. **Create Access service token** `stb-gateway-worker` in Zero Trust/API
   (one-year expiry). Store the client ID/secret only in the consumer
   (Chesstatic Worker) secrets; never in git/browser code. For this deployment
   the token ID is `983ba2ac-bbbf-4409-81e1-92c8430f0999`.
5. **Deploy the Worker**:
   ```sh
   cd deploy/cloudflare/stb-gateway-worker
   npx wrangler deploy
   ```
   Confirm output URL `https://stb-gateway.mohar7.workers.dev` and bindings
   `env.STB_GATEWAY` (VPC Service) + `env.GATEWAY_RATE_LIMITER`
   (120 requests/60 s).
6. **Protect the Worker with Access** (Worker destination, no zone needed).
   Create a self-hosted Access app with destination
   `{"type":"worker","worker_id":"<worker-tag>"}`, and one policy:
   ```json
   {
     "name": "STB Worker service token",
     "decision": "non_identity",
     "include": [{"service_token": {"token_id": "<service-token-id>"}}]
   }
   ```
   For this deployment the app ID is
   `0ec5cabc-bc6e-4a51-baa6-bf7dd4267c5f`, destination worker tag is
   `41cfe8035a0041cf97d50238ae4d2160`, and token ID is
   `983ba2ac-bbbf-4409-81e1-92c8430f0999`. Do not add user/email policies.
   Verify no token -> Access 403 (wrong token -> 401) before the Worker runs.
7. **Start cloudflared**:
   ```sh
   install -o root -g root -m 0755 deploy/stb/start-cloudflared.sh /root/start-cloudflared.sh
   setsid /root/start-cloudflared.sh >/dev/null 2>&1 </dev/null &
   curl -fsS http://127.0.0.1:20241/ready
   ```
   Expected `readyConnections` > 0. Log is `/root/cloudflared.log`.
8. **Boot/watchdog**: boot script starts `/root/start-cloudflared.sh`;
   watchdog checks `127.0.0.1:20241` (restarts launcher) and rotates
   `/root/cloudflared.log` at 5 MiB to `.log.1`. Backups:
   `~/boot-backups/start-ssh.sh.bak-20270101-134912` and
   `~/boot-backups/sshd-watchdog.sh.bak-20270101-134912`. Validate with
   `sh -n`/`bash -n`. Never reboot without user confirmation; never leave
   `.bak` files in `~/.termux/boot/`.

## Verification / smoke

From the workstation (requires Access token + gateway key):

```sh
BASE_URL=https://stb-gateway.mohar7.workers.dev \
  ACCESS_CLIENT_ID=<id> ACCESS_CLIENT_SECRET=<secret> \
  GATEWAY_KEY=<key> ./scripts/smoke-gateway.sh

# controlled concurrent burst (429 + Retry-After + JSON error body):
BASE_URL=https://stb-gateway.mohar7.workers.dev \
  ACCESS_CLIENT_ID=<id> ACCESS_CLIENT_SECRET=<secret> \
  GATEWAY_KEY=<key> SMOKE_BURST=1 ./scripts/smoke-gateway.sh
```

Direct loopback checks on the STB (no Access headers):

```sh
. /root/inference-router.env
curl -fsS http://127.0.0.1:20241/ready
curl -fsS http://127.0.0.1:8082/healthz
BASE_URL=http://127.0.0.1:8095 GATEWAY_KEY="$STB_GATEWAY_KEY" ./scripts/smoke-gateway.sh
```

Smoke coverage and 2027-01-01 baseline:

- Access gate: no token -> 403; wrong token -> 401; valid service token +
  gateway key -> 200. Gateway status without bearer key -> 401 JSON.
- Allowed routes: real sample WAV `{"text":"Rd4"}`; Maia move JSON; Stockfish
  move JSON; `/v1/status` load/version snapshot.
- Blocked paths: `/dashboard/`, `/metrics`, `/voice-asr/health`,
  `/v1/chat/completions`, `/v1/chess/stockfish/analyze`, `/v1/models` ->
  404 JSON (Access blocks unauthenticated requests first; authenticated
  requests hit the Worker allowlist); wrong method -> 405 JSON; >2 MiB ->
  413 `too_large` JSON; overload/rate-limit -> 429/503 JSON + `Retry-After`.
- Public via `workers.dev` (through Access + Worker + VPC tunnel + nginx +
  router): real sample WAV returned `{"text":"Rd4"}` in ~3.8 s total,
  `X-Stb-Inference-Ms: 2385` (other run 3116), `X-Stb-Load: ok`,
  `Cache-Control: no-store`, `X-Stb-*` headers intact. Loopback baseline on
  the same day was ~2.75 s inference (`X-Stb-Inference-Ms: 2752`), Maia
  ~0.28 s, Stockfish ~1.1-1.5 s. Compare public inference latency against
  `model_gateway.slow_latency: 2500ms` when tuning Chesstatic fallback
  prompts; the public path adds network/tunnel overhead.
- Burst probe (`SMOKE_BURST=1`, 180 `GET /v1/status` with 40 parallel curls):
  passed and observed 172x200 + 8x429 with JSON error body and `Retry-After`
  without taking down the gateway; the exact mix varies between runs because
  the Workers limiter is coarse/approximate and nginx/router enforce the
  strict origin limits.
- STB LAN ports 8082/8091/8092/8093/8094/8095 are closed from the LAN;
  nginx `:8080/dashboard/` and `/voice-asr/` still work. SSH on 2222 is not
  reachable through the public URL; no OpenVSCode/general TinyASR exposure.
- Logs never contain raw audio, transcripts, FENs, gateway keys, or Access
  secrets. Worker/nginx/router responses use `Cache-Control: no-store`.

## Secret/key rotation

Gateway bearer key (`STB_GATEWAY_KEY`, origin defense-in-depth):

1. Generate a new random key; update `/root/inference-router.env` on the STB
   and restart the router (`reload` supports config, but env changes need a
   process restart), or add the new key to config via reload then retire old.
2. Update `STB_GATEWAY_KEY` in the consumer (Chesstatic Worker) secrets
   atomically. The `stb-gateway` ingress Worker does not hold this key; it
   forwards the caller's `Authorization` header.
3. Verify old key -> 401, new key -> smoke pass, then remove old key.

Cloudflare Access service token:

1. Create a replacement service token (or rotate the secret in Access),
   update the app policy to include the new token ID if a new token was
   created, and remove the old token from the policy only after cutover.
2. Update `STB_ACCESS_CLIENT_ID` / `STB_ACCESS_CLIENT_SECRET` in the consumer
   (Chesstatic Worker) secrets; never send them to browsers.
3. Verify missing/old token -> 401/403 at Access and new token -> smoke pass.
   The ingress Worker holds no Access secret; Access validates at the edge.

Tunnel credentials: if rotated/recreated, replace
`/root/.cloudflared/<tunnel-id>.json` (`0600`), update `config.yml`/VPC
service if the tunnel ID changes, restart cloudflared, and verify
`127.0.0.1:20241/ready`.

## Rollback

- **Disable public ingress immediately:** delete/disable the `stb-gateway`
  Worker (or its `workers.dev` route) and delete/disable the Access app; then
  stop cloudflared and remove it from boot/watchdog using the timestamped
  backups (`~/boot-backups/*.bak-20270101-134912`). No DNS record exists to
  remove because VPC mode uses no ingress/DNS. LAN services and Mission
  Control remain unchanged.
- **Restore origin layering:** restore previous nginx
  `stb-gateway-public` snapshot and reload; remove the symlink if desired.
  Router/config/launcher snapshots from the initial deployment are
  `*.bak-20270101-132606` (binary backup `*.bak-20270101-132922`); restore
  only if the loopback gateway itself is being rolled back.
- Keep Mission Control loopback/LAN-only. Never leave `.bak` scripts in
  `~/.termux/boot/`; store them in `~/boot-backups/`.
- If a Cloudflare-managed zone is added later, the same loopback stack can be
  migrated to a named-tunnel hostname + hostname-scoped Access app/WAF without
  changing the STB allowlist or router configuration.

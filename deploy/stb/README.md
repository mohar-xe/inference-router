# STB public ingress runbook (Cloudflare Tunnel + nginx allowlist + router gateway)

Status (2027-01-01): **loopback-only deployment is live on the STB.**
- Router gateway running on `127.0.0.1:8082` with auth + model gateway
  (built from this repo, version `stb-gateway-a077035`).
- ChessASR `:8093`, Maia `:8092`, Stockfish `:8091` rebound to `127.0.0.1`
  (LAN access to ChessASR remains via nginx `:8080/voice-asr/`).
- Dedicated public allowlist listener live on `127.0.0.1:8095`; smoke tests
  passed against it.
- `cloudflared` is **not installed / no tunnel is configured** yet. **Public
  activation requires the user-approved Cloudflare-managed hostname and
  tunnel credentials.** Do not invent/enable a hostname or use a quick
  `trycloudflare.com` tunnel.
- Router is in boot + watchdog scripts; the already-running watchdog process
  keeps its old in-memory loop until next watchdog restart or reboot (same
  precedent as the dashboard/ChessASR additions). Router was started manually
  and is running now.

## Architecture

```text
Browser
  -> Chesstatic Worker /api/*  (origin checks, per-client limits, secrets)
  -> Cloudflare Access service token + WAF/rate limit
  -> Cloudflare Tunnel hostname (outbound-only cloudflared on STB)
  -> nginx 127.0.0.1:8095 (exact path allowlist)
  -> inference-router 127.0.0.1:8082 (bearer auth, queue, breaker, status)
  -> ChessASR 127.0.0.1:8093 / Maia 127.0.0.1:8092 / Stockfish 127.0.0.1:8091
```

No port forwarding, router changes, or public exposure of Mission Control
(8094), OpenVSCode (8081), SSH, ADB, general TinyASR (8090), chat routes, or
`/metrics`/`/healthz`/`/readyz`.

## Files

- `config.stb.example.yaml` (repo root): loopback-only router gateway config
  with auth, rate limits, queueing, health checks, and breaker settings.
- `deploy/stb/nginx-public.conf`: dedicated `127.0.0.1:8095` server block that
  allowlists only:
  - `POST /v1/audio/transcriptions`
  - `POST /v1/chess/maia/move`
  - `POST /v1/chess/stockfish/move`
  - `GET /v1/status`
- `deploy/stb/cloudflared-config.yml.example`: named-tunnel template
  (placeholders only; never commit real credentials).
- `deploy/stb/start-inference-router.sh`: launcher reading
  `/root/inference-router.env` (`STB_GATEWAY_KEY`) and running the router.
- `scripts/smoke-gateway.sh`: external smoke test (auth, allowlist, moves,
  oversized body, optional controlled burst check).

## Prerequisites / decisions before activation

1. **Approved hostname**: pick a Cloudflare-managed zone hostname (e.g. an
   approved subdomain) and confirm it with the user. Keep it out of templates
   until approved.
2. **Cloudflare plan features**: confirm Access service tokens and WAF/rate
   limit rules are available on the account/zone. Free-plan rule limits apply;
   keep the WAF rule coarse and let router/Worker enforce per-client limits.
3. **cloudflared on armhf/armv7**: verified 2027-01-01:
   - STB: `uname -m` = `armv7l`, `dpkg --print-architecture` = `armhf`.
   - Upstream GitHub release `2026.12.2` publishes
     `cloudflared-linux-armhf` (and `.deb`). No `cloudflared` binary is
     installed on the STB yet.
   - After hostname approval, download the official `cloudflared-linux-armhf`
     asset over HTTPS, verify the published checksum/signature, and install it
     root-only (e.g. `/root/.cloudflared/cloudflared`). Do not fake a binary,
     install an unverified binary, or switch to a quick tunnel.
4. **Secrets**: generate a strong bearer key (`openssl rand -hex 32`) and keep
   it only in `/root/inference-router.env` (0600) and the Worker secret
   `STB_GATEWAY_KEY`. Cloudflare Access service token credentials live only in
   Worker secrets and the Access policy.

## Install on STB (loopback-only first)

Back up any files you replace with timestamped names (never leave old boot
scripts in a directory that executes them).

1. Build/install the router binary (armv7 example):
   ```sh
   CGO_ENABLED=0 GOOS=linux GOARCH=arm GOARM=7 \
     go build -trimpath -ldflags "-s -w -X main.version=$(git rev-parse --short HEAD)" \
     -o inference_router ./cmd/inference_router
   ```
   Copy to `/root/inference-router/inference_router` (keep a `.bak` copy).
2. Install config and env (root-only):
   ```sh
   install -o root -g root -m 0600 config.stb.example.yaml /root/inference-router/config.yaml
   printf 'STB_GATEWAY_KEY=%s\n' "$(openssl rand -hex 32)" > /root/inference-router.env
   chmod 600 /root/inference-router.env
   install -o root -g root -m 0755 deploy/stb/start-inference-router.sh /root/start-inference-router.sh
   ```
   Ensure `/root/inference-router/config.yaml` does not contain literal
   secrets beyond the `${STB_GATEWAY_KEY}` reference.
3. Loopback hardening:
   - Verify ChessASR, Maia, Stockfish bind/accept on `127.0.0.1` and remove
     LAN `0.0.0.0` exposure where existing LAN consumers (nginx 8080/dashboard)
     use loopback. Document any LAN beta exception explicitly.
   - Router itself listens only on `127.0.0.1:8082`.
   - Keep Mission Control LAN-only at `/dashboard/` on nginx 8080.
4. Install the dedicated public listener template as
   `/etc/nginx/sites-available/stb-gateway-public` and symlink under
   `sites-enabled/`; `nginx -t && nginx -s reload` (or restart). Confirm
   `ss -ltnp` shows `127.0.0.1:8095`.
5. Verify locally on the STB (router directly and through the nginx
   allowlist; update `scripts/smoke-gateway.sh` on the STB first):
   ```sh
   . /root/inference-router.env
   curl -s http://127.0.0.1:8082/healthz
   curl -s -H "Authorization: Bearer $STB_GATEWAY_KEY" http://127.0.0.1:8082/v1/status
   BASE_URL=http://127.0.0.1:8082 GATEWAY_KEY="$STB_GATEWAY_KEY" ./scripts/smoke-gateway.sh
   BASE_URL=http://127.0.0.1:8095 GATEWAY_KEY="$STB_GATEWAY_KEY" ./scripts/smoke-gateway.sh
   ```
   `nginx-public.conf` maps oversized bodies and disallowed paths to the same
   JSON error contract (`413 too_large`, `404 invalid_request`). Start via
   `/root/start-inference-router.sh`; port 8082 is in boot/watchdog (backups in
   `~/boot-backups/`). Add cloudflared to boot/watchdog only after the tunnel
   is configured; validate with `sh -n`/`bash -n`. Do not reboot without user
   confirmation.

## Cloudflare Tunnel + Access/WAF (after hostname approval)

1. Create named tunnel and DNS route:
   ```sh
   cloudflared tunnel create stb-chesstatic
   cloudflared tunnel route dns stb-chesstatic <APPROVED_HOSTNAME>
   ```
2. Install `/root/.cloudflared/config.yml` from the template (0600) and
   credentials JSON (0600). Never commit either.
3. Enable Cloudflare Access on `<APPROVED_HOSTNAME>` with a **service token**
   policy for the Chesstatic Worker only (browser clients never receive Access
   credentials or the gateway bearer key). Add a coarse WAF/rate-limiting rule,
   bypass cache for `/v1/*`, and require HTTPS/Full (strict) TLS at Cloudflare.
4. Configure Worker secrets with the gateway key + Access client id/secret.
5. Start cloudflared with backoff/log rotation, add to boot/watchdog, and
   verify from outside the LAN:
   ```sh
   BASE_URL=https://<APPROVED_HOSTNAME> GATEWAY_KEY=<key> ./scripts/smoke-gateway.sh
   ```
   Also verify `/dashboard/`, `/metrics`, `/voice-asr/`, OpenVSCode, SSH, and
   general TinyASR are unreachable through the public hostname while LAN
   Mission Control still works.

## Smoke coverage / baseline

- Valid sample WAV returns `{"text": ...}`; Maia/Stockfish return valid moves;
  `/v1/status` requires auth and returns load/latency/circuit snapshot.
- Missing/wrong key -> 401 JSON; disallowed path/method -> 403/404/405 JSON.
- >2 MiB -> 413 `too_large`; overload/rate-limit -> 503/429 + `Retry-After`.
- No raw audio, transcript, FEN, secret, hostname, or internal IP in logs or
  responses.
- Measured 2027-01-01 on loopback through nginx `127.0.0.1:8095`: ChessASR
  real WAV `{"text":"Rd4"}` in ~2.75 s (`X-Stb-Inference-Ms: 2752`,
  `X-Stb-Load: ok`); Maia rohit ~0.28 s; Stockfish skill 5 move ~1.1-1.5 s;
  `/v1/status` EWMA values were ChessASR ~1.56 s, Maia ~0.20 s, Stockfish
  ~1.12 s after smoke. Smoke passed auth/allowlist/move/oversize/method
  checks; LAN ports 8082/8091/8092/8093/8094/8095 were closed while nginx
  `:8080/dashboard/` and `/voice-asr/` stayed reachable. Public baseline
  through the tunnel still needs to be measured after hostname approval, then
  compared with `model_gateway.slow_latency` (2500ms default) for Chesstatic
  fallback prompts.

## Key rotation

1. Generate a new key; update `/root/inference-router.env` on STB and restart
   router (reload supports config, env file needs process restart), or deploy
   an additional auth key via config reload and then retire the old one.
2. Update Worker secret `STB_GATEWAY_KEY` atomically and redeploy the Worker.
3. Verify old key returns 401, new key passes smoke, remove old key.
4. Rotate Cloudflare Access service-token secret similarly in Access + Worker.

## Rollback

- Stop/disable cloudflared tunnel service/boot entry and remove the nginx
  `stb-gateway-public` symlink (or restore timestamped backup) -> public
  ingress stops; LAN services and Mission Control remain unchanged.
- Restore previous router binary/config/launcher from timestamped backups and
  restart. Keep Mission Control loopback/LAN-only.
- Never leave `.bak` scripts in `~/.termux/boot/`; store backups in
  `~/boot-backups/`.

# Inference Router

A production-grade LLM inference router in Go (stdlib + `gopkg.in/yaml.v3`).
It sits between your applications and one or more OpenAI-compatible LLM
backends (with partial Anthropic header shaping — see Known limitations),
providing intelligent routing, automatic failover, circuit breaking, rate
limiting, caching, streaming passthrough, backend health checks, and
Prometheus metrics.

**Design brief: high depth, small width.** Every subsystem is a focused package
with real production semantics — no kitchen-sink features half-implemented.

---

## Why this router

Three things set this project apart from the typical "thin proxy over a
framework" inference gateway:

**1. A full production resilience stack in pure stdlib.** The circuit breaker
(sliding-window ring with a zero-allocation hot path, ~5.8 ns/op to allow,
345 ns/op to record), the EWMA latency estimator with idle decay, backend
cooldown, health-gated failover, multi-dimension token-bucket rate limiting,
and hot reload that preserves breaker state across config swaps — all
implemented from scratch in Go's standard library with exactly one external
dependency (`gopkg.in/yaml.v3`). ~5k lines, fully testable, no service mesh,
no Redis, no framework.

**2. Streaming that never hangs.** SSE passthrough forces the `stream` flag
upstream, relays frames with flushing, cancels the upstream body the moment
the client disconnects, and converts upstream failures into proper SSE
`error` frames — a non-2xx response can never leave a client hanging on an
empty stream or crash the router with a nil dereference.

**3. Operational completeness.** Config hot-reload swaps routing, rate-limit
rules, and cache sizing atomically while preserving circuit state; labeled
per-backend metrics (`router_breaker_state{backend=...}`,
`router_upstream_status_total{code=...}`) expose exactly what is happening;
backend `health_path` polling gates traffic; every retry knob
(`retry_on_timeout`, `backend_cooldown`, `Retry-After` capping) is wired,
tested, and documented — nothing is a config placeholder.

---

## Quick start

```bash
export OPENAI_API_KEY=... ANTHROPIC_API_KEY=... ROUTER_API_KEY=...
cp config.example.yaml config.yaml
go run ./cmd/inference_router -config config.yaml
```

Send a request exactly like hitting OpenAI directly:

```bash
curl http://localhost:8080/v1/chat/completions \
  -H "Authorization: Bearer $ROUTER_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-4o","stream":true,"messages":[{"role":"user","content":"hi"}]}'
```

### Endpoints

| Path | Purpose |
|---|---|
| `POST /v1/chat/completions` | Chat completions (sync + SSE streaming) |
| `POST /v1/completions` | Completions (sync + SSE streaming) |
| `POST /v1/embeddings` | Embeddings (sync) |
| `GET  /v1/models` | List of configured models |
| `POST /v1/audio/transcriptions` | ChessASR gateway (multipart, fixed upstream path) — when `model_gateway.enabled` |
| `POST /v1/chess/maia/move` | Maia bot move gateway — when `model_gateway.enabled` |
| `POST /v1/chess/stockfish/move` | Stockfish move gateway — when `model_gateway.enabled` |
| `GET  /v1/status` | Authenticated model-gateway load/latency snapshot — when `model_gateway.enabled` |
| `GET  /healthz` | Health (down while draining) |
| `GET  /readyz` | Readiness (draining, or no healthy backends when `server.require_healthy_backend`) |
| `GET  /livez` | Liveness |
| `GET  /metrics` | Prometheus text exposition |

All three inference routes share one handler path: exact-match cache lookup
happens before rate limiting (cache hits consume no limiter tokens and are
never rate-limited), then limits are applied, then the request is routed.
Cached responses only exist for non-streaming 2xx upstream responses.

Optional auth: static bearer keys (constant-time compare). `X-Tenant-ID`,
`X-Request-Id` (generated if absent and echoed in response + logs), and OpenAI
org/project headers pass through to upstreams. Successful responses carry
`X-Backend` and `X-Route-Name`; cache hits carry `X-Cache: HIT`.

---

## Chess model gateway (STB)

The router can also act as the single authenticated, allowlisted gateway for
the home STB's three chess model services. It is configured separately from
text LLM routes via `model_gateway:` (see
[`config.stb.example.yaml`](config.stb.example.yaml)); no arbitrary upstream
path or URL is ever accepted from callers.

| Route | Upstream (fixed) | Request rules | Response allowlist |
|---|---|---|---|
| `POST /v1/audio/transcriptions` | ChessASR `POST /v1/audio/transcriptions` | `multipart/form-data` with boundary, raw multipart bytes forwarded unchanged, 2 MiB cap, query only `language`/`response_format` | `{"text": "..."}` |
| `POST /v1/chess/maia/move` | Maia `POST /move` | JSON <= 8 KiB: `fen` required/bounded, `bot` allowlisted, optional finite `temperature` 0–5, integer `seed`; unknown fields rejected | `uci`, `san`, `p`, `winProb`, `bot` |
| `POST /v1/chess/stockfish/move` | Stockfish `POST /move` | JSON <= 8 KiB: `fen` required/bounded; optional `skill` 0–20, `elo` 1320–3190, `depth` 1–20, `movetime_ms` 50–2000, `timeout_ms` 50–10000; unknown fields rejected | `bestmove`, `uci`, `pv`, `scoreCp`, `mate`, `depth`, `nodes` |

All model routes are bearer-authenticated by the normal `auth` config and are
rate-limited by the global rule plus an optional per-service `rate_limit`.
Inference POSTs are **never retried** after dispatch. Each model service has
bounded `capacity` (max in-flight), `max_queue`, and `queue_timeout`; a full
queue or queue timeout returns `503 overloaded` with `Retry-After`, while a
rate limit returns `429 rate_limited` with `Retry-After`. Unhealthy backends
and open circuits return `503 unavailable`; upstream timeouts return `504
timeout`. Health probes never take a concurrency slot or count as model load.

Responses (success and failures where measurable) include:

- `X-Request-Id`, `X-Stb-Model` (`chess-asr-v1` | `maia` | `stockfish`)
- `X-Stb-Inference-Ms`, `X-Stb-Queue-Wait-Ms`, `X-Stb-Queue-Depth`
- `X-Stb-Load` (`ok` | `busy` | `overloaded`)
- `X-Stb-Circuit` (`closed` | `open` | `half_open`)

`busy` means the service is at capacity, has queued work, or its EWMA latency
exceeds `model_gateway.slow_latency`. `overloaded` means queue full, queue
timeout, circuit open, unhealthy, or recent overload shedding. `Cache-Control:
no-store` is set on every model response.

### Model error contract

```json
{
  "error": {
    "code": "overloaded | rate_limited | unavailable | timeout | invalid_request | too_large | unauthorized",
    "message": "short safe message",
    "retry_after_ms": 1000
  }
}
```

Internal hostnames, IPs, request bodies, audio, transcripts, FENs, upstream
error bodies, and secrets are never included in responses or logs.

### `GET /v1/status`

Requires normal auth (never exempt). Returns a cheap, non-blocking snapshot:

```json
{
  "version": "v1.2.3",
  "load": "ok",
  "backends": {
    "chessasr": {
      "model": "chess-asr-v1",
      "healthy": true,
      "in_flight": 0,
      "capacity": 1,
      "queue_depth": 0,
      "queue_max": 2,
      "ewma_latency_ms": 2410,
      "circuit_state": "closed",
      "load": "ok",
      "last_success_at": "2027-01-01T12:00:00Z",
      "last_error_at": null
    }
  }
}
```

### Client identity behind a tunnel

`server.trusted_proxies` is an optional CIDR allowlist. Forwarding headers
(`CF-Connecting-IP`, then `X-Forwarded-For`) are used for rate-limit identity
**only** when the immediate peer is in that list. With an empty list (default),
client-supplied forwarding headers are ignored. Behind local nginx/cloudflared
on the STB, set `["127.0.0.1/32", "::1/128"]` and have nginx pass
`CF-Connecting-IP`.

Deployment assets for the STB tunnel/nginx allowlist/runbook live in
[`deploy/stb/`](deploy/stb/README.md).

---

## How routing works

1. **Route lookup.** A request's `model` field selects a `route` — exact model
   match, or the catch-all route (no `models`). Only backends listed in that
   route are eligible.
2. **Strategy.** The route's strategy orders eligible candidates:
   - `latency` — lowest **EWMA** (half-life-decayed) latency first.
   - `weighted` — weighted shuffle; heavier backends lead more often.
   - `priority` — explicit backend `priority` (lower wins).
3. **Circuit breaking.** Each backend has a sliding-window circuit breaker.
   Open breakers are moved to the tail; half-open states admit a bounded number
   of probes. Backends with EWMA latency above `slow_latency` are softly
   deprioritised.
4. **Health checks.** Backends with health checks enabled are probed
   concurrently every 5s (`GET base_url + health_path`, with auth headers and
   the backend's own `health_timeout`); unhealthy backends are skipped by
   `pickBackend` until they recover. `health_check: off` disables probing so
   the backend stays eligible regardless of any path response.
5. **Attempts.** The router tries up to `retry.max_attempts` times. A 2xx/3xx
   stops immediately (3xx responses, including `Location`, are passed through
   unchanged without counting as a backend failure; the upstream client does
   not follow redirects itself). A retryable status (429, 5xx, 408, 504, or a
   custom `retry_statuses` entry) triggers failover to the next candidate with
   exponential backoff + jitter, honoring `Retry-After` (capped at
   `retry.max_backoff`). Transport timeouts are only retried when
   `retry_on_timeout` is set.
6. **Breaker outcome rules.** Only backend-attributable outcomes feed the
   breaker and park the backend: transport errors (excluding caller
   cancellation), 429, 408, 504, 5xx, and configured `retry_statuses`. Client
   errors such as 400/404/422 and 3xx redirects are passed through without
   touching breaker or cooldown state. If the caller cancels or disconnects,
   the outcome is ignored entirely. Circuit breaker state is updated on
   success (2xx) and attributable failures; redirects and client errors are
   neutral.
7. **Model rewrite.** A route can rewrite the requested model via
   `route.model_rewrite`; each backend can additionally rewrite via a
   `model_map` and/or a `model_prefix` before forwarding.

### Streaming

`{"stream":true}` requests take the streaming path: the router opens the upstream
connection, forces the `stream:true` flag, and relays SSE frames to the client
with flushing. Client disconnects cancel the request context so upstream bodies
are drained promptly. Non-2xx responses (before or instead of a stream) are
returned as SSE `error` frames with the upstream status and message — never a
hung connection or a 500.

---

## Resilience primitives

- **Circuit breaker** (`internal/resilience`): closed/open/half-open states,
  sliding ring buffer of outcomes (no allocation on the hot path), trip on
  `≥ min_samples` with `failures ≥ failure_threshold` and
  `failures/total ≥ failure_rate`. Cooldown, half-open probe limit, consecutive
  successes to close, and EWMA slow-latency rejection.
- **EWMA latency** (`internal/resilience`): time-decaying moving average with
  half-life; idle decay pulls stale peaks toward zero so a recovered backend is
  not persistently penalised.
- **Rate limiter** (`internal/ratelimit`): multi-dimension token bucket
  (`ip`/`tenant`/`model` keys), lazy refill, `Retry-After` on rejection, bounded
  bucket count with idle eviction janitor (restarted on every reload).
- **Failover**: backend granularity; per-attempt selection re-checks breaker,
  cooldown, and health state; the failed backend rotates to the tail.
- **Backend health checks**: concurrent `health_path` polling with per-backend
  `health_timeout` and auth headers; results gate candidate selection.
  `health_check: off` disables probes. Common real-world paths:
  - llama.cpp: `health_path: /health`
  - vLLM: `health_path: /health`
  - Ollama: `health_path: /api/tags`
  - Anthropic API: no `/healthz`; leave `health_check: off` unless your proxy
    exposes a health route.

---

## Caching

Exact-match response caching (request model + body hash; body matching can be
disabled per route with `cache.match_body: false`) with per-route TTL, bounded
entry size and count. Only non-streaming **2xx** responses from routes with a
`cache:` rule are cached — error responses are never cached. Routes can set
their own entry cap via `cache.max_size`; otherwise the global
`cache.max_size` applies. Hits emit `X-Cache: HIT` and a
`router_cache_hits_total` metric.

---

## Observability

`/metrics` emits Prometheus text format, dependency-free:

- `router_requests_total`, `router_errors_total`, `router_backend_errors_total`
- `router_latency_seconds` (histogram)
- `router_upstream_status_total{code="..."}` (per upstream status code)
- `router_rate_limited_total`, `router_cache_hits_total`, `router_retries_total`
- `router_breaker_state{backend="..."}` (gauge per backend),
  `router_breaker_trips_total{backend="..."}`
- `router_inflight`
- Model gateway: `router_model_requests_total{backend,code}`, `router_model_overload_total{backend}`, `router_model_in_flight{backend}`, `router_model_queue_depth{backend}`, `router_model_ewma_latency_seconds{backend}`, histograms `router_model_queue_wait_seconds` and `router_model_inference_seconds`

Structured logging (JSON or plain) with request ids and per-request latency.
Model gateway logs record route, status, request id, queue wait, and inference
time only — never bodies, audio, transcripts, or FENs. `/metrics` is internal
and must not be exposed on a public tunnel hostname.

---

## Performance

Measured on this machine (`go1.26.5 linux/amd64`, Intel Core i3-5005U
@ 2.00 GHz, 2 cores / 4 threads) with `make bench` (`-benchtime=2s
-count=2`, no `-race` — race detection would skew numbers). Values below are
the mean of two runs; run `make bench` on your own hardware for comparable
figures.

| Benchmark | ops | ns/op | allocs/op |
|---|---:|---:|---:|
| Server chat completion, full stack, 4 concurrent clients (`httptest` + mock upstream) | 15,800 | 144,900 | 212 |
| Router `Execute` end-to-end vs mock upstream, breaker **on** | 14,600 | 166,600 | 92 |
| Router `Execute` end-to-end vs mock upstream, breaker **off** | 14,800 | 161,700 | 92 |
| `weightedShuffle` (3 backends) | 16,500,000 | 145.0 | 0 |
| `Breaker.Allow` (closed circuit) | 513,000,000 | 4.8 | 0 |
| `Breaker.Success` (ring record, window scan only on failures) | 7,600,000 | 315.0 | 0 |
| `EWMA.Add` | 12,900,000 | 183.0 | 0 |
| `Limiter.Allow` (same key, bucket warm) | 7,000,000 | 339.0 | 1 |
| `Limiter.Allow` (unique key, eviction pressure) | 5,900,000 | 419.0 | 1 |
| Cache `Set`+`Get` (hot key) | 5,200,000 | 447.0 | 1 |
| Cache `Set` at capacity (eviction) | 4,900,000 | 459.0 | 2 |
| `shapeBody` passthrough (no rewrite) | 250,000,000 | 9.8 | 0 |
| `shapeBody` with model rewrite | 270,000 | 7,830 | 36 |
| `hasStreamFlag` | 39,400,000 | 65.0 | 0 |
| Metrics `Counter` increment | 26,500,000 | 89.7 | 0 |
| Metrics `Histogram` record | 20,900,000 | 111.0 | 0 |
| Metrics `Render` (50 series) | 58,800 | 39,765 | 165 |

Notes on the hot paths:

- **Circuit breaker admission and latency tracking are allocation-free**
  (`0 B/op`). Trip evaluation is deferred to failure records — a success can
  never newly satisfy the trip conditions, so the window scan runs only on
  failures; `Allow` is ~65x cheaper than a success record (4.8 vs 315 ns/op).
- **The server benchmark is end-to-end**: HTTP client → middleware chain
  (auth, rate limit, logging, metrics) → routing → mock upstream → response,
  run with `b.RunParallel` over `GOMAXPROCS` (4 concurrent clients here).
  Measured aggregate throughput is ~6,900 req/s (1/144.9 µs) and per-client
  ~1,700 req/s on this low-power 2-core laptop CPU. The remaining allocations
  are dominated by the HTTP transport and JSON handling, not the router
  internals.

---

## Configuration

See [`config.example.yaml`](config.example.yaml) for all options. Highlights:

- `${VAR}` / `${VAR:default}` env substitution inside the YAML
- `server`, `logging`, `auth`, `rate_limit`, `cache`, `retry`, `breaker`,
  `backends`, `routes`, `model_gateway`
- `server.trusted_proxies` controls when forwarding headers may supply client
  identity for rate limiting (empty by default = never trust them)
- `model_gateway` enables the fixed ChessASR/Maia/Stockfish gateway with
  per-service `max_body_bytes`, `capacity`, `max_queue`, `queue_timeout`,
  health gating, circuit breaking, and optional `rate_limit`
- [`config.stb.example.yaml`](config.stb.example.yaml) is a complete
  loopback-only STB gateway config (no text LLM backends required)
- Backend protocols: `openai` (OpenAI-compatible) and `anthropic`
  (`x-api-key` / `anthropic-version` shaping)
- Backend `timeout` bounds non-streaming calls (streaming is bounded by the
  caller's context, so long streams are never cut off)
- Route `model_rewrite` and per-backend `model_map`/`model_prefix`
- Backend `health_path` enables periodic liveness polling; `health_check: on|off`
  explicitly enables/disables probes and `health_timeout` bounds each probe
  (default 5s)
- `server.require_healthy_backend: true` makes `/readyz` return 503 when all
  backends are unhealthy; `/healthz` and `/readyz` also return 503 while draining
- Backend `capacity` limits concurrent requests and streams; a stream holds its
  slot until the response body is closed

### Hot reload

The config is watched via a poller (disable with `-reload 0`). On change (valid
parse) the reload is surgical:

- **Backends:** an unchanged backend config with unchanged breaker tuning keeps
  its exact runtime (connection pool, capacity semaphore, breaker state, health
  and cooldown flags). If a backend's config changes, it gets a new client but
  carries its `healthy`/`cooldown` state by backend name; its breaker state is
  preserved unless breaker tuning changed, in which case a new breaker is built
  with the new tuning. Replaced/removed clients close their idle connections
  after the swap (in-flight connections are unaffected).
- **Rate limiter:** kept as-is (including bucket state and janitor) when the
  global + per-route rate-limit rules are unchanged; rebuilt only when those
  rules change.
- **Response cache:** kept as-is (including cached entries) when the global
  cache config and per-route cache rules are unchanged; rebuilt only when that
  config changes.
- **Auth and logging:** auth config is read per request, so key rotation,
  enable/disable, and exempt-path changes take effect immediately; log level and
  JSON format update atomically on the existing logger.
- **Per-request isolation:** each request freezes its config snapshot and
  routing policy at entry, so an in-flight request never observes a mix of old
  and new config.

Parse errors keep the previous config live and are logged. `SIGTERM`/`SIGINT`
trigger graceful shutdown (drains in-flight requests up to
`server.shutdown_timeout`).

---

## Known limitations

This project is deliberately small and single-binary; the following are known
gaps at the current commit, not hidden behaviour:

- **Anthropic support is partial.** `protocol: anthropic` shapes headers
  (`x-api-key` + `anthropic-version`) and can be used against an
  Anthropic-compatible proxy, but request/response bodies and SSE frames are
  still OpenAI-shaped. A full Anthropic Messages adapter (system prompt move,
  `max_tokens`, stop sequences, content-block mapping) is not implemented yet.
- **Single-replica state.** Rate limits, budgets, and caches are in-process.
  Running multiple replicas multiplies effective limits and does not share
  cache entries.
- **Token-aware limits and budgets are not implemented.** Rate limits count
  requests per second, not tokens or dollars.
- **No semantic cache, request coalescing, or shared Redis/Postgres stores.**
- **Health checks default to `/healthz`.** Set `health_path` (or
  `health_check: off`) for llama.cpp, vLLM, Ollama, Anthropic, or other
  upstreams with different health endpoints.
- **Model gateway is single-process and STB-shaped.** Capacity/queue state,
  rate limits, breakers, and status live in memory in one process. It exposes
  only the three fixed model routes plus `/v1/status`; there is no arbitrary
  proxy path, no analysis route (Stockfish `/analyze` is intentionally not
  exposed), and no cross-replica coordination. Public exposure still requires
  the Access-protected `stb-gateway` Worker + Workers VPC/outbound tunnel +
  nginx allowlist per `deploy/stb/` and `deploy/cloudflare/stb-gateway-worker/`
  (Workers Rate Limiting is a coarse edge guard where a zone-level WAF is not
  available).

Corrections to earlier README claims: streaming relays now flush each frame
(the response writer wrapper preserves `http.Flusher`); 3xx responses are
passed through with `Location` and are not breaker failures; auth config is
read per request; health checks are concurrent and have per-backend timeouts.

## Project layout

```
cmd/inference_router   entrypoint (flags, signals, reload wiring)
internal/config         schema, env substitution, validation, defaults, watcher
internal/provider       upstream HTTP clients (OpenAI/Anthropic shaping, health checks)
internal/gateway        fixed ChessASR/Maia/Stockfish gateway (queues, health, breakers, status)
internal/resilience     circuit breaker + EWMA latency
internal/ratelimit      token-bucket limiter
internal/cache          TTL response cache
internal/metrics        dependency-free Prometheus registry
internal/router         route resolution, strategies, failover, retry, health gating
internal/server         middleware, handlers, SSE streaming, health
```

---

## Architecture

Request flow, end to end (Mermaid; ASCII rendering follows):

```mermaid
flowchart LR
    C[Client] -->|POST /v1/chat/completions| SRV[HTTP server]
    subgraph SRV["internal/server — middleware chain"]
        AUTH[Auth · bearer keys] --> RL[Rate limiter · global + route rules]
        RL --> MID[Request-ID · logging · metrics]
    end
    MID --> RTR[Router]
    subgraph RTR["internal/router — routing core"]
        RTE[Route lookup · model match / catch-all] --> ST[Strategy · latency / weighted / priority]
        ST --> BRK[Circuit breaker · sliding window + EWMA]
        BRK --> FL[Failover + retry · backoff · Retry-After · cooldown]
    end
    FL -->|model rewrite · model_map| UP[Upstreams]
    UP -->|"OpenAI-compatible / Anthropic"| P1[Backend 1]
    UP --> P2[Backend 2]
    CACHE[(Response cache · per-route TTL)] -.lookup/set.-> MID
    HLTH[Health poller · every 5s] -.probe.-> P1
    HLTH -.probe.-> P2
```

```
   client
     |
     | POST /v1/chat/completions
     v
 internal/server ──────────────────────────────── internal/router ────────────┐
 | auth (static keys)      |                     | route lookup (model)       |
 | rate limit (global+route|                     | strategy: latency/weighted |
 |   token buckets)        |                     | circuit breaker per backend|
 | request-id / log / metr |<-- cache hit/set -- |   (sliding window + EWMA)  |
 | metrics exposition      |                     | failover / retry / health |
                          |                     | model rewrite              |
                          v                     v
                          internal/provider  ──▶  upstreams (OpenAI / Anthropic)
```

Dependencies between packages (each edge is an import):

```mermaid
flowchart TD
    CMD[cmd/inference_router] --> SVR[internal/server]
    SVR --> RTR[internal/router]
    SVR --> CFG[internal/config]
    SVR --> MET[internal/metrics]
    SVR --> LIM[internal/ratelimit]
    SVR --> CCH[internal/cache]
    RTR --> PRV[internal/provider]
    RTR --> RES[internal/resilience]
    RTR --> LIM
    RTR --> CFG
    RTR --> MET
    PRV --> CFG
    RES --> CFG
```

`internal/resilience` and `internal/metrics` are leaf packages with no
dependencies on the rest of the router, so they can be lifted into other
projects as-is. The only external module dependency in the whole tree is
`gopkg.in/yaml.v3` (config parsing); everything else is the Go standard
library.

---

## Development

```bash
make build      # go build -o bin/inference_router
make test       # go test -race ./...
make ci         # gofmt check + vet + race tests + build
make bench      # go test -bench . -benchmem -run '^$' ./...
make vet        # go vet ./...
make fmt        # gofmt -w cmd internal
make run        # go run with config.yaml
```

Run the full test suite:

```bash
go test -race ./...
```

Tests cover the circuit breaker (trip/recover/slow), EWMA decay, the rate
limiter, model rewriting (route + backend level), failover, circuit-break
routing, backend cooldown, health-check gating, retry-on-timeout policy,
streaming (including upstream error frames), caching (hits, error exclusion,
embeddings), auth, rate limiting, request-id logging, config
parsing/env substitution/hot-reload, reload-under-concurrency, and metrics
exposition — all with mock upstream servers and deterministically-injectable
clocks.

## Container

```bash
docker build -t inference-router .
docker run --rm -p 8080:8080 \
  -e OPENAI_API_KEY=... -e ANTHROPIC_API_KEY=... -e ROUTER_API_KEY=... \
  -v "$PWD/config.yaml:/app/config.yaml" \
  inference-router
```
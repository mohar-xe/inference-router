# Inference Router

A production-grade LLM inference router in Go (stdlib + `gopkg.in/yaml.v3`).
It sits between your applications and one or more LLM backends (OpenAI-compatible
and Anthropic), providing intelligent routing, automatic failover, circuit
breaking, rate limiting, caching, streaming passthrough, backend health
checks, and Prometheus metrics.

**Design brief: high depth, small width.** Every subsystem is a focused package
with real production semantics — no kitchen-sink features half-implemented.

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
| `GET  /healthz` | Readiness (down while draining) |
| `GET  /livez` | Liveness |
| `GET  /metrics` | Prometheus text exposition |

Optional auth: static bearer keys (constant-time compare). `X-Tenant-ID`,
`X-Request-Id` (generated if absent and echoed in response + logs), and OpenAI
org/project headers pass through to upstreams. Successful responses carry
`X-Backend` and `X-Route-Name`; cache hits carry `X-Cache: HIT`.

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
4. **Health checks.** Backends with a `health_path` are probed periodically
   (GET `base_url + health_path`, every 5s); unhealthy backends are skipped by
   `pickBackend` until they recover.
5. **Attempts.** The router tries up to `retry.max_attempts` times. A 2xx/3xx
   stops immediately. A retryable status (429, 5xx, timeout, or a custom
   `retry_statuses` entry) triggers failover to the next candidate with
   exponential backoff + jitter, honoring `Retry-After` (capped at
   `retry.max_backoff`). Transport timeouts are only retried when
   `retry_on_timeout` is set; after any failed attempt the backend is parked
   for `retry.backend_cooldown` so it is not tried again immediately.
6. **Model rewrite.** A route can rewrite the requested model via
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
- **Backend health checks**: periodic `health_path` polling with a bounded
  timeout; results gate candidate selection.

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

Structured logging (JSON or plain) with request ids and per-request latency.

---

## Configuration

See [`config.example.yaml`](config.example.yaml) for all options. Highlights:

- `${VAR}` / `${VAR:default}` env substitution inside the YAML
- `server`, `logging`, `auth`, `rate_limit`, `cache`, `retry`, `breaker`,
  `backends`, `routes`
- Backend protocols: `openai` (OpenAI-compatible) and `anthropic`
  (`x-api-key` / `anthropic-version` shaping)
- Backend `timeout` bounds non-streaming calls (streaming is bounded by the
  caller's context, so long streams are never cut off)
- Route `model_rewrite` and per-backend `model_map`/`model_prefix`
- Backend `health_path` enables periodic liveness polling

### Hot reload

The config is watched via a poller (disable with `-reload 0`). On change (valid
parse), routing, rate-limit rules, and cache sizing are swapped atomically;
circuit-breaker state for surviving backends is preserved, and the rate
limiter's eviction janitor is retired and restarted. Parse errors keep the
previous config live and are logged. `SIGTERM`/`SIGINT` trigger graceful
shutdown (drains in-flight requests up to `server.shutdown_timeout`).

---

## Project layout

```
cmd/inference_router   entrypoint (flags, signals, reload wiring)
internal/config         schema, env substitution, validation, defaults, watcher
internal/provider       upstream HTTP clients (OpenAI/Anthropic shaping, health checks)
internal/resilience     circuit breaker + EWMA latency
internal/ratelimit      token-bucket limiter
internal/cache          TTL response cache
internal/metrics        dependency-free Prometheus registry
internal/router         route resolution, strategies, failover, retry, health gating
internal/server         middleware, handlers, SSE streaming, health
```

---

## Development

```bash
make build      # go build -o bin/inference_router
make test       # go test -race ./...
make vet        # go vet + gofmt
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
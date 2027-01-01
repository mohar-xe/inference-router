# STB gateway Worker (`https://stb-gateway.mohar7.workers.dev`)

Public entry point for the STB model gateway when no custom Cloudflare zone is
available. It is **live** and protected by the **Worker-scoped Cloudflare
Access app `STB model gateway`**
(`0ec5cabc-bc6e-4a51-baa6-bf7dd4267c5f`) with a single **Service Auth**
(`non_identity`) policy for the `stb-gateway-worker` service token
(`983ba2ac-bbbf-4409-81e1-92c8430f0999`). Browser/user login policies are
intentionally absent.

- Worker tag: `41cfe8035a0041cf97d50238ae4d2160` (used as the Access
  destination `{"type":"worker","worker_id":"..."}`; survives redeploys).
- `wrangler.jsonc` binds the `STB_GATEWAY` Workers VPC Service
  (`01a2d17e-cf1d-7231-a409-87c8d8027585`: HTTP `127.0.0.1:8095` through the
  outbound-only `stb-gateway` named tunnel, no public ingress/DNS) and a
  coarse `GATEWAY_RATE_LIMITER` Workers Rate Limiting binding
  (120 requests/60 s per Cloudflare location, shared key). This replaces
  zone-level WAF, which cannot be configured without a Cloudflare zone.
- `src/index.js` allowlists only:
  - `POST /v1/audio/transcriptions` (2 MiB)
  - `POST /v1/chess/maia/move` (8 KiB)
  - `POST /v1/chess/stockfish/move` (8 KiB)
  - `GET /v1/status`
- Other paths return JSON 404, wrong methods return JSON 405, oversized
  declared bodies return JSON 413, and rate-limit/upstream failures return
  JSON 429/503 with `Retry-After`.
- The Worker forwards only `Authorization`, `Content-Type`, and a bounded
  `X-Request-Id` to `http://stb-gateway.internal:8095` through the VPC binding.
  It does not add CORS or trust client forwarding identity headers. It holds
  no secrets: the consumer (Chesstatic Worker) supplies the Access token
  headers (validated at the edge) and its gateway bearer key.
- Responses keep the gateway error contract and `X-Stb-*` headers, with
  `Cache-Control: no-store`.

Deploy (tested with wrangler 4.176.0, logged in to account
`36bf53432d522ba8485d965bafa566da`):

```sh
npx wrangler deploy
```

Redeploying the same Worker keeps the Access protection. For a fresh account
or recreated Worker, create the Access app/policy with the new Worker tag
immediately after deploy; full setup and verification are documented in
`deploy/stb/README.md`.

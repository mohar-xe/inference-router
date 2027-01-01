// STB model gateway Worker.
//
// Public entry point on workers.dev, protected by Cloudflare Access (service
// token only). The Worker talks to the STB through a Workers VPC binding over
// an outbound-only named Cloudflare Tunnel; no public tunnel hostname or DNS
// record is created. The origin nginx :8095 allowlist and inference-router
// bearer auth remain in place behind the tunnel.

const ALLOWED = new Map([
  ["/v1/audio/transcriptions", { method: "POST", maxBody: 2 * 1024 * 1024 }],
  ["/v1/chess/maia/move", { method: "POST", maxBody: 8 * 1024 }],
  ["/v1/chess/stockfish/move", { method: "POST", maxBody: 8 * 1024 }],
  ["/v1/status", { method: "GET", maxBody: 0 }],
]);

const UPSTREAM_ORIGIN = "http://stb-gateway.internal:8095";

function jsonError(status, code, message, extraHeaders = {}) {
  const headers = new Headers(extraHeaders);
  headers.set("Content-Type", "application/json");
  headers.set("Cache-Control", "no-store");
  return new Response(
    JSON.stringify({ error: { code, message, retry_after_ms: 0 } }),
    { status, headers },
  );
}

function forwardHeaders(request) {
  const headers = new Headers();
  const auth = request.headers.get("Authorization");
  if (auth) headers.set("Authorization", auth);
  const contentType = request.headers.get("Content-Type");
  if (contentType) headers.set("Content-Type", contentType);
  const requestId = request.headers.get("X-Request-Id");
  if (requestId && /^[A-Za-z0-9._-]{1,128}$/.test(requestId)) {
    headers.set("X-Request-Id", requestId);
  }
  return headers;
}

function responseHeaders(upstream) {
  const headers = new Headers();
  const allow = [
    "Content-Type",
    "Cache-Control",
    "Retry-After",
    "WWW-Authenticate",
    "X-Request-Id",
    "X-Stb-Model",
    "X-Stb-Inference-Ms",
    "X-Stb-Queue-Wait-Ms",
    "X-Stb-Queue-Depth",
    "X-Stb-Load",
    "X-Stb-Circuit",
  ];
  for (const name of allow) {
    const value = upstream.headers.get(name);
    if (value) headers.set(name, value);
  }
  if (!headers.has("Cache-Control")) headers.set("Cache-Control", "no-store");
  return headers;
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const route = ALLOWED.get(url.pathname);
    if (!route) {
      return jsonError(404, "invalid_request", "not found");
    }
    if (request.method !== route.method) {
      return jsonError(405, "invalid_request", "method not allowed", {
        Allow: route.method,
      });
    }

    const declaredLength = request.headers.get("Content-Length");
    if (declaredLength) {
      const n = Number(declaredLength);
      if (Number.isFinite(n) && n > route.maxBody) {
        return jsonError(413, "too_large", "request body too large");
      }
    }

    if (env.GATEWAY_RATE_LIMITER) {
      const { success } = await env.GATEWAY_RATE_LIMITER.limit({
        key: "stb-gateway",
      });
      if (!success) {
        return jsonError(429, "rate_limited", "too many requests", {
          "Retry-After": "1",
        });
      }
    }

    const target = new URL(UPSTREAM_ORIGIN);
    target.pathname = url.pathname;
    target.search = url.search;

    const init = {
      method: request.method,
      headers: forwardHeaders(request),
      redirect: "manual",
    };
    if (request.method !== "GET" && request.method !== "HEAD") {
      init.body = request.body;
    }

    let upstream;
    try {
      upstream = await env.STB_GATEWAY.fetch(new Request(target, init), {
        signal: AbortSignal.timeout(20000),
      });
    } catch (err) {
      return jsonError(503, "unavailable", "stb gateway unavailable", {
        "Retry-After": "1",
      });
    }

    return new Response(upstream.body, {
      status: upstream.status,
      statusText: upstream.statusText,
      headers: responseHeaders(upstream),
    });
  },
};

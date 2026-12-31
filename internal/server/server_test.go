package server

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"inference_router/internal/config"
)

func discardLogger() *Logger {
	return NewLogger(io.Discard, "error", false)
}

// newTestServer builds a server + httptest handler from a config template,
// wiring one mock upstream.
func newTestServer(t *testing.T, mutate func(*config.Config), upstream http.Handler) (*Server, *httptest.Server) {
	t.Helper()
	up := httptest.NewServer(upstream)
	t.Cleanup(up.Close)

	cfg := &config.Config{}
	cfg.Logging.Level = "error"
	cfg.Server.Addr = ":0"
	cfg.Server.MaxBodyBytes = 1 << 20
	cfg.Retry.MaxAttempts = 2
	cfg.Retry.BackoffBase = 5 * time.Millisecond
	cfg.Breaker.Enabled = false
	cfg.Cache.Enabled = false
	cfg.Auth.Enabled = false
	cfg.Backends = []config.Backend{
		{Name: "up", BaseURL: up.URL, Protocol: config.ProtocolOpenAI, Weight: 1},
	}
	cfg.Routes = []config.Route{
		{Name: "default", Models: nil, Strategy: config.StrategyLatency, Backends: []string{"up"}},
	}
	if mutate != nil {
		mutate(cfg)
	}
	s, err := New(cfg, discardLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return s, ts
}

func chatBody(model string) string {
	return fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}]}`, model)
}

func TestServerReloadPreservesCache(t *testing.T) {
	var hits atomic.Int64
	s, ts := newTestServer(t, func(c *config.Config) {
		c.Cache.Enabled = true
		c.Cache.DefaultTTL = time.Minute
		c.Cache.MaxSize = 10
		c.Cache.MaxEntryBytes = 1 << 20
		c.Routes[0].Cache = &config.CacheRule{TTL: time.Minute}
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"cmpl-%d"}`, hits.Load())
	}))
	body := chatBody("gpt-4")
	post := func() (*http.Response, string) {
		resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("POST: %v", err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return resp, string(b)
	}
	post()
	next := *s.cfg.Load()
	next.Logging.Level = "warn"
	if err := s.Reload(&next); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	resp, got := post()
	if resp.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("cache entry lost across reload: X-Cache=%q body=%s", resp.Header.Get("X-Cache"), got)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 upstream hit after cached reload, got %d", hits.Load())
	}
}

func TestServerReloadPreservesLimiter(t *testing.T) {
	s, ts := newTestServer(t, func(c *config.Config) {
		c.RateLimit.Enabled = true
		c.RateLimit.RPS = 0.001
		c.RateLimit.Burst = 1
		c.RateLimit.Keys = []string{"ip"}
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"ok"}`)
	}))
	post := func() int {
		resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(chatBody("gpt-4")))
		if err != nil {
			t.Fatalf("POST: %v", err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}
	if got := post(); got != 200 {
		t.Fatalf("first request = %d, want 200", got)
	}
	if got := post(); got != http.StatusTooManyRequests {
		t.Fatalf("second request = %d, want 429", got)
	}
	next := *s.cfg.Load()
	next.Logging.Level = "warn"
	if err := s.Reload(&next); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if got := post(); got != http.StatusTooManyRequests {
		t.Fatalf("bucket state lost across reload: got %d, want 429", got)
	}
}

func TestServerChatCompletion(t *testing.T) {
	_, ts := newTestServer(t, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"cmpl-1","object":"chat.completion","choices":[]}`)
	}))
	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(chatBody("gpt-4")))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, body)
	}
	if got := resp.Header.Get("X-Backend"); got != "up" {
		t.Fatalf("expected X-Backend=up, got %q", got)
	}
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "cmpl-1") {
		t.Fatalf("unexpected body: %s", body)
	}
}

func TestServerAuthRequired(t *testing.T) {
	_, ts := newTestServer(t, func(c *config.Config) {
		c.Auth.Enabled = true
		c.Auth.Keys = []string{"secret-1"}
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "{}")
	}))

	// No key -> 401.
	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(chatBody("gpt-4")))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}
	resp.Body.Close()

	// Wrong key -> 401.
	req, _ := http.NewRequest("POST", ts.URL+"/v1/chat/completions", strings.NewReader(chatBody("gpt-4")))
	req.Header.Set("Authorization", "Bearer wrong")
	resp2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	if resp2.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for wrong key, got %d", resp2.StatusCode)
	}
	resp2.Body.Close()

	// Correct key -> 200.
	req3, _ := http.NewRequest("POST", ts.URL+"/v1/chat/completions", strings.NewReader(chatBody("gpt-4")))
	req3.Header.Set("Authorization", "Bearer secret-1")
	resp3, err := http.DefaultClient.Do(req3)
	if err != nil {
		t.Fatalf("auth request: %v", err)
	}
	defer resp3.Body.Close()
	if resp3.StatusCode != 200 {
		t.Fatalf("expected 200, got %d", resp3.StatusCode)
	}
}

func TestServerRateLimit(t *testing.T) {
	var hits atomic.Int64
	_, ts := newTestServer(t, func(c *config.Config) {
		c.RateLimit.Enabled = true
		c.RateLimit.RPS = 2
		c.RateLimit.Burst = 2
		c.RateLimit.Keys = []string{"ip"}
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		fmt.Fprint(w, "{}")
	}))

	statuses := make([]int, 0, 5)
	for i := 0; i < 5; i++ {
		resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(chatBody("gpt-4")))
		if err != nil {
			t.Fatalf("POST #%d: %v", i, err)
		}
		statuses = append(statuses, resp.StatusCode)
		resp.Body.Close()
	}
	if statuses[0] != 200 || statuses[1] != 200 {
		t.Fatalf("expected first two 200, got %v", statuses)
	}
	for _, s := range statuses[2:] {
		if s != http.StatusTooManyRequests {
			t.Fatalf("expected 429 after burst, got %v", statuses)
		}
	}
	if hits.Load() != 2 {
		t.Fatalf("expected exactly 2 upstream hits, got %d", hits.Load())
	}
}

func TestServerCache(t *testing.T) {
	var hits atomic.Int64
	_, ts := newTestServer(t, func(c *config.Config) {
		c.Cache.Enabled = true
		c.Cache.DefaultTTL = time.Minute
		c.Routes[0].Cache = &config.CacheRule{TTL: time.Minute}
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"cmpl-cached"}`)
	}))

	body := chatBody("gpt-4")
	for i := 0; i < 3; i++ {
		resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("POST #%d: %v", i, err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 upstream hit due to cache, got %d", hits.Load())
	}
}

func TestServerCacheSkipsErrors(t *testing.T) {
	var hits atomic.Int64
	_, ts := newTestServer(t, func(c *config.Config) {
		c.Cache.Enabled = true
		c.Cache.DefaultTTL = time.Minute
		c.Routes[0].Cache = &config.CacheRule{TTL: time.Minute}
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":{"message":"bad"}}`)
	}))

	for i := 0; i < 3; i++ {
		resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(chatBody("gpt-4")))
		if err != nil {
			t.Fatalf("POST #%d: %v", i, err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	if hits.Load() != 3 {
		t.Fatalf("expected 3 upstream hits (errors must not be cached), got %d", hits.Load())
	}
}

func TestServerStreaming(t *testing.T) {
	_, ts := newTestServer(t, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		fl := w.(http.Flusher)
		fmt.Fprint(w, "data: {\"id\":\"1\"}\n\n")
		fl.Flush()
		fmt.Fprint(w, "data: [DONE]\n\n")
		fl.Flush()
	}))

	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"gpt-4","stream":true,"messages":[]}`))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("expected SSE content type, got %q", ct)
	}
	sc := bufio.NewScanner(resp.Body)
	var frames []string
	for sc.Scan() {
		frames = append(frames, sc.Text())
	}
	joined := strings.Join(frames, "\n")
	if !strings.Contains(joined, `"id":"1"`) || !strings.Contains(joined, "[DONE]") {
		t.Fatalf("unexpected SSE frames: %q", joined)
	}
}

// TestServerStreamingFlushesFirstFrame verifies the first SSE frame reaches
// the client before the upstream finishes its stream, even through the
// logging statusWriter middleware.
func TestServerEmbeddingsCacheHitSkipsRateLimit(t *testing.T) {
	var hits atomic.Int64
	_, ts := newTestServer(t, func(c *config.Config) {
		c.Cache.Enabled = true
		c.Cache.DefaultTTL = time.Minute
		c.Cache.MaxSize = 10
		c.Cache.MaxEntryBytes = 1 << 20
		c.Routes[0].Cache = &config.CacheRule{TTL: time.Minute}
		c.RateLimit.Enabled = true
		c.RateLimit.RPS = 0.001
		c.RateLimit.Burst = 1
		c.RateLimit.Keys = []string{"ip"}
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"data":[{"embedding":[0.1]}]}`)
	}))

	post := func(body string) int {
		resp, err := http.Post(ts.URL+"/v1/embeddings", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("POST embeddings: %v", err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}
	body := `{"model":"gpt-4","input":"hello"}`
	if got := post(body); got != 200 {
		t.Fatalf("first embeddings = %d, want 200", got)
	}
	// Cache hit must bypass the rate limiter even though the burst is spent.
	if got := post(body); got != 200 {
		t.Fatalf("cached embeddings = %d, want 200 (cache must precede rate limit)", got)
	}
	if got := post(`{"model":"gpt-4","input":"other"}`); got != http.StatusTooManyRequests {
		t.Fatalf("uncached embeddings over limit = %d, want 429", got)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 upstream hit, got %d", hits.Load())
	}
}

func TestServerSync503RecordsMetricsAndPassesBody(t *testing.T) {
	s, ts := newTestServer(t, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, `{"error":{"message":"backend overloaded"}}`)
	}))
	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(chatBody("gpt-4")))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", resp.StatusCode)
	}
	if !strings.Contains(string(body), "backend overloaded") {
		t.Fatalf("expected upstream 503 body passthrough, got %s", body)
	}
	render := s.metrics.Render()
	if !strings.Contains(render, `router_upstream_status_total{code=503} 1`) {
		t.Fatalf("missing 503 upstream status counter:\n%s", render)
	}
	if !strings.Contains(render, "router_errors_total 1") {
		t.Fatalf("missing error counter:\n%s", render)
	}
}

func TestServerReadyzBackendHealth(t *testing.T) {
	var healthOK atomic.Bool
	healthOK.Store(false)
	s, ts := newTestServer(t, func(c *config.Config) {
		c.Server.RequireHealthyBackend = true
		c.Backends[0].HealthPath = "/healthz"
		c.Backends[0].HealthCheck = "on"
		c.Backends[0].HealthTimeout = 200 * time.Millisecond
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			if healthOK.Load() {
				w.WriteHeader(http.StatusOK)
			} else {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			return
		}
		fmt.Fprint(w, `{}`)
	}))

	getReady := func() int {
		resp, err := http.Get(ts.URL + "/readyz")
		if err != nil {
			t.Fatalf("GET /readyz: %v", err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}
	s.router.CheckHealth(context.Background())
	if got := getReady(); got != http.StatusServiceUnavailable {
		t.Fatalf("readyz with all backends unhealthy = %d, want 503", got)
	}
	healthOK.Store(true)
	s.router.CheckHealth(context.Background())
	if got := getReady(); got != http.StatusOK {
		t.Fatalf("readyz after recovery = %d, want 200", got)
	}
}

func TestServerAuthReloadRotation(t *testing.T) {
	s, ts := newTestServer(t, func(c *config.Config) {
		c.Auth.Enabled = true
		c.Auth.Keys = []string{"old-key"}
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "{}")
	}))

	post := func(key string) int {
		req, _ := http.NewRequest("POST", ts.URL+"/v1/chat/completions", strings.NewReader(chatBody("gpt-4")))
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST: %v", err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}
	if got := post("old-key"); got != 200 {
		t.Fatalf("old key before reload = %d, want 200", got)
	}

	next := *s.cfg.Load()
	next.Auth = config.Auth{Enabled: true, Keys: []string{"new-key"}}
	if err := s.Reload(&next); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if got := post("old-key"); got != 401 {
		t.Fatalf("old key after rotation = %d, want 401", got)
	}
	if got := post("new-key"); got != 200 {
		t.Fatalf("new key after rotation = %d, want 200", got)
	}

	// Disable auth: no key now works.
	next = *s.cfg.Load()
	next.Auth = config.Auth{Enabled: false}
	if err := s.Reload(&next); err != nil {
		t.Fatalf("Reload disable: %v", err)
	}
	if got := post(""); got != 200 {
		t.Fatalf("auth disabled = %d, want 200", got)
	}

	// Exempt path: no key works for the exempt route only.
	next = *s.cfg.Load()
	next.Auth = config.Auth{Enabled: true, Keys: []string{"new-key"}, ExemptPaths: []string{"/v1/chat/completions"}}
	if err := s.Reload(&next); err != nil {
		t.Fatalf("Reload exempt: %v", err)
	}
	if got := post(""); got != 200 {
		t.Fatalf("exempt path without key = %d, want 200", got)
	}
}

func TestServerStreamingFlushesFirstFrame(t *testing.T) {
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	_, ts := newTestServer(t, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		fmt.Fprint(w, "data: {\"id\":\"first\"}\n\n")
		fl.Flush()
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
		fl.Flush()
	}))

	req, _ := http.NewRequest("POST", ts.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"gpt-4","stream":true,"messages":[]}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()

	lineCh := make(chan string, 1)
	go func() {
		br := bufio.NewReader(resp.Body)
		line, _ := br.ReadString('\n')
		lineCh <- line
	}()
	select {
	case line := <-lineCh:
		if !strings.Contains(line, `"id":"first"`) {
			t.Fatalf("unexpected first line: %q", line)
		}
	case <-time.After(time.Second):
		t.Fatal("first SSE frame did not arrive before upstream EOF (flushing broken)")
	}
	close(release)
	rest, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(rest), "[DONE]") {
		t.Fatalf("expected [DONE] after release, got %q", rest)
	}
}

func TestServerRedirectLocationForwarded(t *testing.T) {
	_, ts := newTestServer(t, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "https://example.com/moved")
		w.WriteHeader(http.StatusFound)
	}))
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(chatBody("gpt-4")))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("expected 302, got %d", resp.StatusCode)
	}
	if loc := resp.Header.Get("Location"); loc != "https://example.com/moved" {
		t.Fatalf("Location not forwarded: %q", loc)
	}
}

func TestServerStreamingUpstreamError(t *testing.T) {
	_, ts := newTestServer(t, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":{"message":"bad request upstream"}}`)
	}))

	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"gpt-4","stream":true,"messages":[]}`))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 400 {
		t.Fatalf("expected 400, got %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("expected SSE error frame content type, got %q", ct)
	}
	if !strings.Contains(string(body), "bad request upstream") {
		t.Fatalf("expected upstream error in SSE frame, got %s", body)
	}
}

func TestServerHealthAndMetrics(t *testing.T) {
	_, ts := newTestServer(t, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "{}")
	}))

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET healthz: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("expected health 200, got %d", resp.StatusCode)
	}

	resp2, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET metrics: %v", err)
	}
	defer resp2.Body.Close()
	b, _ := io.ReadAll(resp2.Body)
	if !strings.Contains(string(b), "router_requests_total") {
		t.Fatalf("metrics missing router_requests_total")
	}
}

func TestServerUpstreamError(t *testing.T) {
	_, ts := newTestServer(t, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		fmt.Fprint(w, `{"error":{"message":"bad upstream","type":"upstream_error"}}`)
	}))

	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(chatBody("gpt-4")))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 502 {
		t.Fatalf("expected 502, got %d", resp.StatusCode)
	}
	// Upstream error body should be preserved.
	if !strings.Contains(string(body), "bad upstream") {
		t.Fatalf("expected upstream error body preserved, got %s", body)
	}
}

func TestServerInvalidJSON(t *testing.T) {
	_, ts := newTestServer(t, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("upstream should not be called")
	}))
	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{not json`))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", resp.StatusCode)
	}
}

func TestServerReloadUnderTraffic(t *testing.T) {
	var hits atomic.Int64
	s, ts := newTestServer(t, func(c *config.Config) {
		c.Cache.Enabled = true
		c.Cache.DefaultTTL = time.Minute
		c.Routes[0].Cache = &config.CacheRule{TTL: time.Minute}
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"cmpl-1"}`)
	}))

	reloadCfg := func() *config.Config {
		cfg := &config.Config{}
		cfg.Logging.Level = "error"
		cfg.Server.Addr = ":0"
		cfg.Server.MaxBodyBytes = 1 << 20
		cfg.Retry.MaxAttempts = 2
		cfg.Breaker.Enabled = false
		cfg.Cache.Enabled = true
		cfg.Cache.DefaultTTL = time.Minute
		cfg.Auth.Enabled = false
		cfg.Backends = []config.Backend{
			{Name: "up", BaseURL: s.cfg.Load().Backends[0].BaseURL, Protocol: config.ProtocolOpenAI, Weight: 1},
		}
		cfg.Routes = []config.Route{
			{Name: "default", Models: nil, Strategy: config.StrategyLatency, Backends: []string{"up"},
				Cache: &config.CacheRule{TTL: time.Minute}},
		}
		return cfg
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(chatBody("gpt-4")))
			if err != nil {
				t.Errorf("POST: %v", err)
				return
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}()

	for i := 0; i < 50; i++ {
		if err := s.Reload(reloadCfg()); err != nil {
			t.Fatalf("Reload: %v", err)
		}
	}
	<-done
	if hits.Load() == 0 {
		t.Fatal("expected upstream traffic during reload")
	}
}

func TestServerEmbeddingsCached(t *testing.T) {
	var hits atomic.Int64
	_, ts := newTestServer(t, func(c *config.Config) {
		c.Cache.Enabled = true
		c.Cache.DefaultTTL = time.Minute
		c.Routes[0].Cache = &config.CacheRule{TTL: time.Minute}
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"data":[{"embedding":[0.1,0.2]}]}`)
	}))

	for i := 0; i < 3; i++ {
		resp, err := http.Post(ts.URL+"/v1/embeddings", "application/json",
			strings.NewReader(`{"model":"gpt-4","input":"hello"}`))
		if err != nil {
			t.Fatalf("POST #%d: %v", i, err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 upstream hit for cached embeddings, got %d", hits.Load())
	}
}

func TestServerRequestIDLogging(t *testing.T) {
	var buf strings.Builder
	s, ts := newTestServer(t, nil, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"cmpl-1"}`)
	}))
	s.log = NewLogger(&buf, "info", false)

	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(chatBody("gpt-4")))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	resp.Body.Close()

	logLine := strings.TrimSpace(buf.String())
	idx := strings.Index(logLine, "request_id=")
	if idx < 0 {
		t.Fatalf("no request_id in log: %q", logLine)
	}
	id := logLine[idx+len("request_id="):]
	if len(id) != 32 {
		t.Fatalf("expected a 32-char generated request id, got %q", id)
	}
}

func TestServerModelsEndpoint(t *testing.T) {
	_, ts := newTestServer(t, func(c *config.Config) {
		c.Routes[0].Models = []string{"gpt-4", "gpt-3.5"}
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "{}")
	}))

	resp, err := http.Get(ts.URL + "/v1/models")
	if err != nil {
		t.Fatalf("GET models: %v", err)
	}
	defer resp.Body.Close()
	var out struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(out.Data) != 2 {
		t.Fatalf("expected 2 models, got %d", len(out.Data))
	}
}

// BenchmarkServerChatCompletion measures the full request path: HTTP client
// -> middleware -> router -> mock upstream -> response, with 8 concurrent
// clients.
func BenchmarkServerChatCompletion(b *testing.B) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"cmpl-bench","object":"chat.completion","choices":[]}`)
	}))
	defer up.Close()

	cfg := &config.Config{}
	cfg.Logging.Level = "error"
	cfg.Server.Addr = ":0"
	cfg.Server.MaxBodyBytes = 1 << 20
	cfg.Retry.MaxAttempts = 1
	cfg.Breaker.Enabled = false
	cfg.Auth.Enabled = false
	cfg.Backends = []config.Backend{
		{Name: "up", BaseURL: up.URL, Protocol: config.ProtocolOpenAI},
	}
	cfg.Routes = []config.Route{
		{Name: "default", Models: nil, Strategy: config.StrategyLatency, Backends: []string{"up"}},
	}
	s, err := New(cfg, discardLogger())
	if err != nil {
		b.Fatal(err)
	}
	ts := httptest.NewServer(s.Handler())
	defer ts.Close()

	body := chatBody("gpt-4")
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
			if err != nil {
				b.Error(err)
				return
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	})
}

// Handlers pass endpoints with a leading slash ("/chat/completions"); the
// upstream path must still be a clean single-slash join.
func TestServerUpstreamPathsHaveNoDoubleSlash(t *testing.T) {
	paths := make(chan string, 3)
	_, ts := newTestServer(t, func(c *config.Config) {
		c.Backends[0].APIVersion = "v1"
	}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths <- r.URL.Path
		fmt.Fprint(w, `{}`)
	}))

	cases := []struct{ route, body, want string }{
		{"/v1/chat/completions", chatBody("gpt-4"), "/v1/chat/completions"},
		{"/v1/completions", `{"model":"gpt-4","prompt":"hi"}`, "/v1/completions"},
		{"/v1/embeddings", `{"model":"gpt-4","input":"hi"}`, "/v1/embeddings"},
	}
	for _, tc := range cases {
		resp, err := http.Post(ts.URL+tc.route, "application/json", strings.NewReader(tc.body))
		if err != nil {
			t.Fatalf("POST %s: %v", tc.route, err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST %s: status %d", tc.route, resp.StatusCode)
		}
		if got := <-paths; got != tc.want {
			t.Errorf("POST %s: upstream path = %q, want %q", tc.route, got, tc.want)
		}
	}
}

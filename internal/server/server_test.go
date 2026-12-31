package server

import (
	"bufio"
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

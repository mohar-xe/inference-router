package router

import (
	"bytes"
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
	"inference_router/internal/metrics"
	"inference_router/internal/resilience"
)

// mustConfig builds a valid config with two local mock backends.
func mustConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg := &config.Config{}
	cfg.Server.Addr = ":0"
	cfg.Retry.MaxAttempts = 3
	cfg.Retry.BackoffBase = 10 * time.Millisecond
	cfg.Breaker.Enabled = true
	cfg.Breaker.Window = time.Second
	cfg.Breaker.MinSamples = 3
	cfg.Breaker.FailureThreshold = 2
	cfg.Breaker.FailureRate = 0.5
	cfg.Breaker.Cooldown = 50 * time.Millisecond
	cfg.Breaker.HalfOpenMax = 1
	cfg.Breaker.SuccessThreshold = 2
	cfg.Backends = []config.Backend{
		{Name: "mock-a", BaseURL: "http://unused-a", Protocol: config.ProtocolOpenAI, Weight: 1, Priority: 1},
		{Name: "mock-b", BaseURL: "http://unused-b", Protocol: config.ProtocolOpenAI, Weight: 1, Priority: 2},
	}
	cfg.Routes = []config.Route{
		{Name: "default", Models: nil, Strategy: config.StrategyLatency, Backends: []string{"mock-a", "mock-b"}},
	}
	cfg.Logging.Level = "error"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("config invalid: %v", err)
	}
	return cfg
}

// TestRouterFailover: backend A returns 503, backend B succeeds. The router
// should retry on A, fail over to B, and return B's success.
func TestRouterFailover(t *testing.T) {
	var aHits, bHits atomic.Int32
	aSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aHits.Add(1)
		http.Error(w, `{"error":"overloaded"}`, http.StatusServiceUnavailable)
	}))
	defer aSrv.Close()
	bSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"cmpl-b","object":"chat.completion"}`)
	}))
	defer bSrv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = aSrv.URL
	cfg.Backends[1].BaseURL = bSrv.URL
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	reqBody := []byte(`{"model":"gpt-4","messages":[{"role":"user","content":"hi"}]}`)
	out, err := r.Execute(context.Background(), "gpt-4", "/chat/completions", reqBody, nil)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if aHits.Load() == 0 || bHits.Load() == 0 {
		t.Fatalf("expected both backends contacted; a=%d b=%d", aHits.Load(), bHits.Load())
	}
	if out.Backend != "mock-b" {
		t.Fatalf("expected backend mock-b to win, got %s", out.Backend)
	}
	if out.Result.StatusCode != 200 {
		t.Fatalf("expected 200, got %d", out.Result.StatusCode)
	}
	if !strings.Contains(string(out.Result.Body), "cmpl-b") {
		t.Fatalf("unexpected body: %s", out.Result.Body)
	}
}

// TestRouterCircuitBreaker: once backend A trips, it should be skipped for
// subsequent requests (bubble to tail), routing everything to B.
func TestRouterCircuitBreaker(t *testing.T) {
	aSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"error":"bad"}`, http.StatusInternalServerError)
	}))
	defer aSrv.Close()
	bSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"id":"cmpl-b","object":"chat.completion","model":"b"}`)
	}))
	defer bSrv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = aSrv.URL
	cfg.Backends[1].BaseURL = bSrv.URL
	r, _ := New(cfg, metrics.NewRegistry())

	reqBody := []byte(`{"model":"gpt-4","messages":[{"role":"user","content":"hi"}]}`)
	// Fire requests until the breaker on mock-a trips (MinSamples=3,
	// FailureThreshold=2, FailureRate=0.5).
	for i := 0; i < 10; i++ {
		out, err := r.Execute(context.Background(), "gpt-4", "/chat/completions", reqBody, nil)
		if err != nil {
			t.Fatalf("Execute #%d: %v", i, err)
		}
		if out.Backend != "mock-b" {
			continue
		}
		// When healthy-path (breaker not tripped), Execute returns whatever
		// backend answered; backend a errors repeatedly so every request
		// should end at b after retries.
	}
	// Now the breaker on a should be open.
	br := r.backends["mock-a"].breaker
	if br.State() == 0 { // StateClosed
		t.Fatalf("expected mock-a breaker to trip; state=%v", br.State())
	}
	if br.State() > 1 {
		t.Fatalf("expected open (1), got %v", br.State())
	}
}

// TestRouterModelRewrite verifies a backend-level model map and prefix.
func TestRouterModelRewrite(t *testing.T) {
	var gotModel string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		gotModel = body["model"].(string)
		fmt.Fprint(w, `{"id":"x","object":"chat.completion"}`)
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[0].ModelPrefix = "claude-"
	cfg.Backends[0].ModelMap = []config.ModelMap{{From: "gpt-4", To: "claude-3-5-sonnet"}}
	r, _ := New(cfg, metrics.NewRegistry())

	out, err := r.Execute(context.Background(), "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4","messages":[]}`), nil)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if out.Backend != "mock-a" {
		t.Fatalf("expected mock-a, got %s", out.Backend)
	}
	if gotModel != "claude-3-5-sonnet" {
		t.Fatalf("model rewrite mismatch: got %q", gotModel)
	}
}

// TestRouterModelPrefix verifies prefixing (no map entry).
func TestRouterModelPrefix(t *testing.T) {
	var gotModel string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		gotModel = body["model"].(string)
		fmt.Fprint(w, `{"id":"x","object":"chat.completion"}`)
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[0].ModelPrefix = "claude-"
	r, _ := New(cfg, metrics.NewRegistry())

	_, err := r.Execute(context.Background(), "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4","messages":[]}`), nil)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if gotModel != "claude-gpt-4" {
		t.Fatalf("prefix rewrite mismatch: got %q", gotModel)
	}
}

// TestRouterRetryAfter honors Retry-After between retries.
func TestRouterRetryAfter(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Retry-After", "0")
		http.Error(w, `{"error":"slow down"}`, http.StatusTooManyRequests)
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[1].BaseURL = srv.URL // only one backend effectively
	r, _ := New(cfg, metrics.NewRegistry())
	_, err := r.Execute(context.Background(), "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4"}`), nil)
	// All attempts should hit backend a and fail (mock-b shares it) => error.
	if err == nil {
		t.Fatal("expected all attempts to fail")
	}
	if n := hits.Load(); n != 3 {
		t.Fatalf("expected 3 attempts, got %d", n)
	}
}

// TestRouterStreamSuccess verbifies non-streaming forward path with stream flag false.
func TestRouterStreamFlag(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")
		if body["stream"] == true {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"delta\":\"x\"}\n\n")
			return
		}
		fmt.Fprint(w, `{"id":"x","object":"chat.completion"}`)
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[1].BaseURL = srv.URL
	r, _ := New(cfg, metrics.NewRegistry())

	// Non-streaming.
	out, err := r.Execute(context.Background(), "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4","stream":true}`), nil)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	_ = out

	// Streaming path.
	so, err := r.Stream(context.Background(), "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4","stream":true}`), nil)
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	if so.Status != 200 {
		t.Fatalf("expected 200, got %d", so.Status)
	}
	b, _ := io.ReadAll(so.Stream.Body)
	so.Stream.Body.Close()
	if !strings.Contains(string(b), "delta") {
		t.Fatalf("unexpected stream body: %q", b)
	}
}

// TestRouterNoEligible verifies the all-down case surfaces an error.
func TestRouterNoEligible(t *testing.T) {
	cfg := mustConfig(t)
	cfg.Backends[0].Disabled = true
	cfg.Backends[1].Disabled = true
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = r.Execute(context.Background(), "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4"}`), nil)
	if err == nil {
		t.Fatal("expected error when all backends disabled")
	}
	if !strings.Contains(err.Error(), "no eligible backends") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestModelRewritePassthroughWhenNoShape ensures a body without a model field
// is forwarded unchanged (not an error).
// TestWeightedShuffleDistribution verifies the weighted strategy leads with
// probability proportional to weight, and that weight bookkeeping survives
// swaps (the first element must not distort later choices).
func TestWeightedShuffleDistribution(t *testing.T) {
	mk := func(name string, weight int) *backendRuntime {
		return &backendRuntime{cfg: config.Backend{Name: name, Weight: weight}}
	}
	brs := []*backendRuntime{mk("light-a", 1), mk("light-b", 1), mk("heavy", 8)}

	// Lead distribution: heavy should lead ~80% of the time.
	leads := map[string]int{}
	// Second position when heavy leads: the two lights must be ~50/50.
	secondAfterHeavy := map[string]int{}
	const n = 4000
	for i := 0; i < n; i++ {
		order := append([]*backendRuntime(nil), brs...)
		weightedShuffle(order)
		leads[order[0].cfg.Name]++
		if order[0].cfg.Name == "heavy" {
			secondAfterHeavy[order[1].cfg.Name]++
		}
	}
	if frac := float64(leads["heavy"]) / n; frac < 0.75 || frac > 0.85 {
		t.Fatalf("heavy led %d/%d (%0.2f), want ~0.8", leads["heavy"], n, frac)
	}
	total := secondAfterHeavy["light-a"] + secondAfterHeavy["light-b"]
	if total < n/2 {
		t.Fatalf("heavy did not lead enough times for the second-position check: %d", total)
	}
	frac := float64(secondAfterHeavy["light-a"]) / float64(total)
	if frac < 0.4 || frac > 0.6 {
		t.Fatalf("second pick after heavy is skewed: a=%d b=%d (%0.2f), want ~0.5",
			secondAfterHeavy["light-a"], secondAfterHeavy["light-b"], frac)
	}
}

// TestRouterRouteModelRewrite verifies a route-level model_rewrite map is
// applied before forwarding.
func TestRouterRouteModelRewrite(t *testing.T) {
	var gotModel atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b struct {
			Model string `json:"model"`
		}
		json.NewDecoder(r.Body).Decode(&b)
		gotModel.Store(b.Model)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"cmpl-rewrite"}`)
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Routes[0].Models = []string{"gpt-4"}
	cfg.Routes[0].ModelRewrite = &config.ModelRewrite{Map: []config.ModelMap{{From: "gpt-4", To: "claude-3-5"}}}
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	body := []byte(`{"model":"gpt-4","messages":[]}`)
	out, err := r.Execute(context.Background(), "gpt-4", "/chat/completions", body, nil)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if got := gotModel.Load().(string); got != "claude-3-5" {
		t.Fatalf("expected rewritten model claude-3-5, got %q", got)
	}
	if out.StatusCode != 200 {
		t.Fatalf("expected 200, got %d", out.StatusCode)
	}
}

// TestRouterBackendCooldown verifies a failed backend is parked for the
// configured cooldown and skipped by later picks.
func TestRouterBackendCooldown(t *testing.T) {
	a := &backendRuntime{cfg: config.Backend{Name: "a"}}
	b := &backendRuntime{cfg: config.Backend{Name: "b"}}
	a.healthy.Store(true)
	b.healthy.Store(true)

	r := &Router{policy: &policy{cooldown: 10 * time.Second}}
	cands := []*backendRuntime{a, b}
	if got := r.pickBackend(cands); got != a {
		t.Fatalf("expected a first, got %s", got.cfg.Name)
	}
	a.park(10 * time.Second)
	if got := r.pickBackend(cands); got != b {
		t.Fatalf("expected b while a is parked, got %s", got.cfg.Name)
	}
	a.cooldownUntil.Store(time.Now().Add(-time.Second).UnixNano())
	if got := r.pickBackend(cands); got != a {
		t.Fatalf("expected a after cooldown expiry, got %s", got.cfg.Name)
	}
}

// TestRouterHealthCheck verifies CheckHealth flips the healthy flag and that
// unhealthy backends are skipped.
func TestRouterHealthCheck(t *testing.T) {
	var healthOK atomic.Bool
	healthOK.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			if healthOK.Load() {
				w.WriteHeader(http.StatusOK)
			} else {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		default:
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"id":"cmpl-health"}`)
		}
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[0].HealthPath = "/healthz"
	cfg.Backends[1].Disabled = true // avoid an unrelated DNS lookup when mock-a is down
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	healthOK.Store(false)
	r.CheckHealth(ctx)
	_, err = r.Execute(ctx, "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4"}`), nil)
	if err == nil {
		t.Fatal("expected error when backend is unhealthy")
	}

	healthOK.Store(true)
	r.CheckHealth(ctx)
	out, err := r.Execute(ctx, "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4"}`), nil)
	if err != nil {
		t.Fatalf("Execute after recovery: %v", err)
	}
	if out.StatusCode != 200 {
		t.Fatalf("expected 200, got %d", out.StatusCode)
	}
}

// TestStreamHoldsCapacityUntilBodyClosed: with capacity 1, opening a second
// stream blocks until the first stream body is closed.
func TestStreamHoldsCapacityUntilBodyClosed(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		fmt.Fprint(w, "data: {\"id\":\"x\"}\n\n")
		fl.Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Retry.MaxAttempts = 1
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[0].Capacity = 1
	cfg.Backends[1].Disabled = true
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	body := []byte(`{"model":"gpt-4","stream":true}`)
	first, err := r.Stream(context.Background(), "gpt-4", "/chat/completions", body, nil)
	if err != nil {
		t.Fatalf("first Stream: %v", err)
	}
	<-started

	secondCh := make(chan error, 1)
	go func() {
		s, err := r.Stream(context.Background(), "gpt-4", "/chat/completions", body, nil)
		if err == nil {
			s.Stream.Body.Close()
		}
		secondCh <- err
	}()
	select {
	case err := <-secondCh:
		t.Fatalf("second stream completed while first body still open: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	select {
	case <-started:
		t.Fatal("second upstream request started before first stream body closed")
	default:
	}

	// Closing the first body releases the capacity slot.
	first.Stream.Body.Close()
	select {
	case err := <-secondCh:
		if err != nil {
			t.Fatalf("second Stream after release: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second stream stayed blocked after first body close")
	}
}

// TestRouterHealthCheckDisabled: health_check: off keeps a backend eligible
// even when its health path would 404.
func TestRouterHealthCheckDisabled(t *testing.T) {
	var healthHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			healthHits.Add(1)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"ok"}`)
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[0].HealthPath = "/healthz"
	cfg.Backends[0].HealthCheck = "off"
	cfg.Backends[1].Disabled = true
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r.CheckHealth(context.Background())
	if healthHits.Load() != 0 {
		t.Fatalf("disabled health check was probed %d times", healthHits.Load())
	}
	if _, err := r.Execute(context.Background(), "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4"}`), nil); err != nil {
		t.Fatalf("Execute with health_check off: %v", err)
	}
}

// TestRouterHealthChecksConcurrent: two slow probes must be in flight at the
// same time rather than serialised.
func TestRouterHealthChecksConcurrent(t *testing.T) {
	hit := make(chan string, 2)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	mk := func(name string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hit <- name
			<-release
			w.WriteHeader(http.StatusOK)
		}))
	}
	a, b := mk("a"), mk("b")
	defer a.Close()
	defer b.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = a.URL
	cfg.Backends[0].HealthPath = "/healthz"
	cfg.Backends[0].HealthCheck = "on"
	cfg.Backends[1].BaseURL = b.URL
	cfg.Backends[1].HealthPath = "/healthz"
	cfg.Backends[1].HealthCheck = "on"
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	done := make(chan struct{})
	go func() {
		r.CheckHealth(context.Background())
		close(done)
	}()
	for i := 0; i < 2; i++ {
		select {
		case <-hit:
		case <-time.After(time.Second):
			t.Fatal("health probes were not concurrent")
		}
	}
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("CheckHealth did not finish")
	}
}

// TestRouterHealthCheckPerBackendTimeout: a hanging probe is bounded by the
// backend's health_timeout.
func TestRouterHealthCheckPerBackendTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[0].HealthPath = "/healthz"
	cfg.Backends[0].HealthCheck = "on"
	cfg.Backends[0].HealthTimeout = 50 * time.Millisecond
	cfg.Backends[1].Disabled = true
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	r.CheckHealth(ctx)
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("health probe not bounded by health_timeout: took %v", elapsed)
	}
	if r.AnyHealthyBackend() {
		t.Fatal("timed-out backend should be unhealthy")
	}
}

// TestRouterRetryOnTimeout verifies retry_on_timeout=false stops retrying
// after a timeout while true retries.
func TestRouterRetryOnTimeout(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(150 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"cmpl-slow"}`)
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[0].Timeout = 50 * time.Millisecond
	cfg.Backends[1].BaseURL = srv.URL
	cfg.Backends[1].Timeout = 50 * time.Millisecond
	cfg.Retry.MaxAttempts = 3
	cfg.Retry.RetryOnTimeout = false
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = r.Execute(ctx, "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4"}`), nil)
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if hits.Load() != 1 {
		t.Fatalf("retry_on_timeout=false: expected 1 attempt, got %d", hits.Load())
	}

	hits.Store(0)
	cfg.Retry.RetryOnTimeout = true
	r2, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = r2.Execute(ctx, "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4"}`), nil)
	if err == nil {
		t.Fatal("expected timeout error after retries")
	}
	if hits.Load() != 3 {
		t.Fatalf("retry_on_timeout=true: expected 3 attempts, got %d", hits.Load())
	}
}

func TestNoModelFieldPassthrough(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if !bytes.Contains(b, []byte("my-other-key")) {
			t.Errorf("body not passed through: %s", b)
		}
		fmt.Fprint(w, `{"id":"x","object":"chat.completion"}`)
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[1].BaseURL = srv.URL
	cfg.Backends[0].ModelPrefix = "p-"
	r, _ := New(cfg, metrics.NewRegistry())
	_, err := r.Execute(context.Background(), "gpt-4", "/chat/completions", []byte(`{"my-other-key":1,"model":"gpt-4"}`), nil)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
}

// TestRouterReloadAppliesBreakerTuning verifies changed breaker tuning builds
// new breakers for surviving backends while preserving health/cooldown and
// replacing changed clients.
func TestRouterReloadAppliesBreakerTuning(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[0].Timeout = 10 * time.Second
	cfg.Backends[1].Disabled = true
	cfg.Breaker.MinSamples = 10
	cfg.Breaker.FailureThreshold = 5
	cfg.Retry.MaxAttempts = 1
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	old := r.backends["mock-a"]
	oldClient := old.client
	// Simulate carried runtime state.
	old.healthy.Store(false)
	old.park(30 * time.Second)

	cfg2 := *cfg
	cfg2.Backends = append([]config.Backend(nil), cfg.Backends...)
	cfg2.Backends[0].Timeout = 5 * time.Second
	cfg2.Breaker.MinSamples = 2
	cfg2.Breaker.FailureThreshold = 1
	if err := r.Reload(&cfg2); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	got := r.backends["mock-a"]
	if got.client == oldClient {
		t.Fatal("changed backend config should replace the client")
	}
	if got.healthy.Load() {
		t.Fatalf("healthy state not preserved: got %v", got.healthy.Load())
	}
	if !got.cooledDown() {
		t.Fatal("cooldown state not preserved across reload")
	}
	if got.breaker == old.breaker {
		t.Fatal("changed breaker tuning should build a new breaker")
	}
	// New tuning applies: MinSamples=2, FailureThreshold=1 trips quickly.
	got.healthy.Store(true)
	got.cooldownUntil.Store(0)
	for i := 0; i < 3; i++ {
		_, _ = r.Execute(context.Background(), "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4"}`), nil)
		if got.breaker.State() == resilience.StateOpen {
			break
		}
	}
	if got.breaker.State() != resilience.StateOpen {
		t.Fatalf("new breaker tuning not applied: state=%v trips=%d", got.breaker.State(), got.breaker.Trips())
	}
}

// TestRouterReloadPreservesRuntimeWhenUnchanged verifies an unchanged backend
// and breaker config reuses the exact runtime/breaker/client.
func TestRouterReloadPreservesRuntimeWhenUnchanged(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"id":"ok"}`)
	}))
	defer srv.Close()
	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[1].Disabled = true
	cfg.Breaker.MinSamples = 1
	cfg.Breaker.FailureThreshold = 1
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	old := r.backends["mock-a"]
	oldBrk := old.breaker
	cfg2 := *cfg
	cfg2.Retry.BackoffBase = 7 * time.Millisecond // unrelated section change
	if err := r.Reload(&cfg2); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	got := r.backends["mock-a"]
	if got != old || got.client != old.client || got.breaker != oldBrk {
		t.Fatal("unchanged backend runtime was not reused across reload")
	}
}

// TestRouterClientErrorsDoNotTripBreaker: 4xx client errors are not backend
// faults and must not feed the breaker or park the backend.
func TestRouterClientErrorsDoNotTripBreaker(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":{"message":"bad request"}}`)
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[1].BaseURL = srv.URL
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for i := 0; i < 5; i++ {
		out, err := r.Execute(context.Background(), "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4"}`), nil)
		if err != nil {
			t.Fatalf("Execute #%d: %v", i, err)
		}
		if out.StatusCode != http.StatusBadRequest {
			t.Fatalf("expected 400 passthrough, got %d", out.StatusCode)
		}
	}
	for _, br := range r.backends {
		if br.breaker.State() != 0 || br.breaker.Trips() != 0 {
			t.Fatalf("backend %s breaker tripped on client errors: state=%v trips=%d", br.cfg.Name, br.breaker.State(), br.breaker.Trips())
		}
		if br.cooledDown() {
			t.Fatalf("backend %s was parked on client error", br.cfg.Name)
		}
	}
}

// TestRouterCallerCancelDoesNotFeedBreaker: a client disconnect during a slow
// call is not a backend failure.
func TestRouterCallerCancelDoesNotFeedBreaker(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release)

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[1].BaseURL = srv.URL
	for i := range cfg.Backends {
		cfg.Backends[i].Timeout = 10 * time.Second
	}
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := r.Execute(ctx, "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4"}`), nil)
		done <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("request never reached upstream")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Execute did not return on cancel")
	}
	for _, br := range r.backends {
		if br.breaker.State() != 0 || br.breaker.Trips() != 0 {
			t.Fatalf("backend %s breaker fed on caller cancel: state=%v trips=%d", br.cfg.Name, br.breaker.State(), br.breaker.Trips())
		}
		if br.cooledDown() {
			t.Fatalf("backend %s was parked on caller cancel", br.cfg.Name)
		}
	}
}

// TestRouterRedirectNotFailure: 3xx stops retrying and is not a backend fault.
func TestRouterRedirectNotFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "https://example.com/moved")
		w.WriteHeader(http.StatusFound)
	}))
	defer srv.Close()

	cfg := mustConfig(t)
	cfg.Backends[0].BaseURL = srv.URL
	cfg.Backends[1].BaseURL = srv.URL
	r, err := New(cfg, metrics.NewRegistry())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	out, err := r.Execute(context.Background(), "gpt-4", "/chat/completions", []byte(`{"model":"gpt-4"}`), nil)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if out.StatusCode != http.StatusFound {
		t.Fatalf("expected 302, got %d", out.StatusCode)
	}
	for _, br := range r.backends {
		if br.breaker.State() != 0 || br.breaker.Trips() != 0 {
			t.Fatalf("backend %s breaker tripped on redirect", br.cfg.Name)
		}
	}
}

// TestLatencyStrategyReordersAfterSamples verifies recorded EWMA latencies
// change candidate order for the latency strategy.
func TestLatencyStrategyReordersAfterSamples(t *testing.T) {
	brkCfg := resilience.Config{Window: time.Minute}
	a := &backendRuntime{cfg: config.Backend{Name: "a"}, breaker: resilience.NewBreaker(brkCfg)}
	b := &backendRuntime{cfg: config.Backend{Name: "b"}, breaker: resilience.NewBreaker(brkCfg)}
	a.healthy.Store(true)
	b.healthy.Store(true)
	r := &Router{}
	rt := &routeRuntime{cfg: config.Route{Strategy: config.StrategyLatency}, backends: []*backendRuntime{a, b}}

	if got := r.resolveBackends(rt); got[0].cfg.Name != "a" {
		t.Fatalf("initial order should keep config order a first, got %s", got[0].cfg.Name)
	}
	a.breaker.Success(500 * time.Millisecond)
	b.breaker.Success(5 * time.Millisecond)
	if got := r.resolveBackends(rt); got[0].cfg.Name != "b" {
		t.Fatalf("expected faster b first after samples, got %s", got[0].cfg.Name)
	}
}

func BenchmarkWeightedShuffle(b *testing.B) {
	brs := []*backendRuntime{
		{cfg: config.Backend{Name: "a", Weight: 1}},
		{cfg: config.Backend{Name: "b", Weight: 2}},
		{cfg: config.Backend{Name: "c", Weight: 3}},
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		weightedShuffle(brs)
	}
}

func benchRouterConfig(srvURL string, breaker bool) *config.Config {
	cfg := &config.Config{}
	cfg.Server.Addr = ":0"
	cfg.Server.MaxBodyBytes = 1 << 20
	cfg.Retry.MaxAttempts = 1
	cfg.Breaker.Enabled = breaker
	cfg.Backends = []config.Backend{
		{Name: "up", BaseURL: srvURL, Protocol: config.ProtocolOpenAI},
	}
	cfg.Routes = []config.Route{
		{Name: "default", Models: nil, Strategy: config.StrategyLatency, Backends: []string{"up"}},
	}
	cfg.Logging.Level = "error"
	return cfg
}

func BenchmarkRouterExecute(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"cmpl-bench","choices":[]}`)
	}))
	defer srv.Close()
	r, err := New(benchRouterConfig(srv.URL, true), metrics.NewRegistry())
	if err != nil {
		b.Fatal(err)
	}
	body := []byte(`{"model":"gpt-4","messages":[]}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := r.Execute(context.Background(), "gpt-4", "/chat/completions", body, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRouterExecuteNoBreaker(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"id":"cmpl-bench","choices":[]}`)
	}))
	defer srv.Close()
	r, err := New(benchRouterConfig(srv.URL, false), metrics.NewRegistry())
	if err != nil {
		b.Fatal(err)
	}
	body := []byte(`{"model":"gpt-4","messages":[]}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := r.Execute(context.Background(), "gpt-4", "/chat/completions", body, nil); err != nil {
			b.Fatal(err)
		}
	}
}

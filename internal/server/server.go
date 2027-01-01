// Package server wires the HTTP layer: middleware (recover, request-id,
// logging, metrics, auth, rate limit), the inference handlers with SSE
// streaming, health/metrics endpoints, graceful shutdown, and reload hooks.
package server

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"inference_router/internal/cache"
	"inference_router/internal/config"
	"inference_router/internal/gateway"
	"inference_router/internal/metrics"
	"inference_router/internal/provider"
	"inference_router/internal/ratelimit"
	"inference_router/internal/router"
)

// Server is the HTTP application.
type Server struct {
	cfg          atomic.Pointer[config.Config]
	router       *router.Router
	metrics      *metrics.Registry
	log          *Logger
	limiter      atomic.Pointer[ratelimit.Limiter]
	cache        atomic.Pointer[cache.Cache]             // shared cache (route rules without max_size)
	routeCaches  atomic.Pointer[map[string]*cache.Cache] // route-scoped caches (rule.max_size > 0)
	modelGateway atomic.Pointer[gateway.Gateway]         // fixed ChessASR/Maia/Stockfish gateway

	// health tracking
	healthy  atomic.Bool
	inflight atomic.Int64

	janitorMu sync.Mutex
	janitors  map[*ratelimit.Limiter]func()
}

// New builds a Server from a config and attaches the runtime pieces.
func New(cfg *config.Config, log *Logger) (*Server, error) {
	// Guard against zero-config construction (tests, misuse): apply field
	// defaults for the fields the server depends on directly.
	if cfg.Server.MaxBodyBytes <= 0 {
		cfg.Server.MaxBodyBytes = 10 << 20
	}
	if cfg.Server.ReadHeaderTimeout <= 0 {
		cfg.Server.ReadHeaderTimeout = 10 * time.Second
	}
	if cfg.Server.IdleTimeout <= 0 {
		cfg.Server.IdleTimeout = 120 * time.Second
	}
	m := metrics.NewRegistry()
	r, err := router.New(cfg, m)
	if err != nil {
		return nil, err
	}

	lim := buildLimiter(cfg)
	if lim != nil {
		r.SetLimiter(lim)
	}
	c := buildSharedCache(cfg)

	s := &Server{
		router:  r,
		metrics: m,
		log:     log,
	}
	s.cfg.Store(cfg)
	s.healthy.Store(true)
	if cfg.ModelGateway.Enabled {
		s.modelGateway.Store(gateway.New(cfg, m))
	}
	if lim != nil {
		s.limiter.Store(lim)
		s.janitorStart(lim)
	}
	if c != nil {
		s.cache.Store(c)
	}
	s.routeCaches.Store(buildRouteCaches(cfg))
	s.registerMetrics()
	return s, nil
}

// buildLimiter compiles global + route rate-limit rules, or nil if none.
func buildLimiter(cfg *config.Config) *ratelimit.Limiter {
	if !cfg.RateLimit.Enabled && !routesHaveLimits(cfg.Routes) && !modelsHaveLimits(cfg.ModelGateway.Services) {
		return nil
	}
	rules := []ratelimit.Rule{}
	if cfg.RateLimit.Enabled {
		rules = append(rules, ratelimit.Rule{Name: "global", RPS: cfg.RateLimit.RPS, Burst: cfg.RateLimit.Burst})
	}
	for _, rt := range cfg.Routes {
		if rt.RateLimit != nil {
			rules = append(rules, ratelimit.Rule{Name: "route:" + rt.Name, RPS: rt.RateLimit.RPS, Burst: rt.RateLimit.Burst})
		}
	}
	for _, mb := range cfg.ModelGateway.Services {
		if mb.RateLimit != nil {
			rules = append(rules, ratelimit.Rule{Name: "model:" + mb.Name, RPS: mb.RateLimit.RPS, Burst: mb.RateLimit.Burst})
		}
	}
	return ratelimit.New(rules, 100_000)
}

// buildSharedCache builds the shared response cache, or nil when disabled.
func buildSharedCache(cfg *config.Config) *cache.Cache {
	if !cfg.Cache.Enabled {
		return nil
	}
	return cache.New(cfg.Cache.MaxSize, cfg.Cache.MaxEntryBytes)
}

// limiterConfigEqual reports whether the global and per-route rate-limit
// rules are unchanged so an existing limiter (and its bucket state) can stay.
func limiterConfigEqual(a, b *config.Config) bool {
	if !reflect.DeepEqual(a.RateLimit, b.RateLimit) {
		return false
	}
	if !reflect.DeepEqual(routeLimits(a), routeLimits(b)) {
		return false
	}
	return reflect.DeepEqual(modelLimits(a), modelLimits(b))
}

func modelLimits(cfg *config.Config) map[string]config.RateLimitRule {
	m := make(map[string]config.RateLimitRule)
	for _, mb := range cfg.ModelGateway.Services {
		if mb.RateLimit != nil {
			m[mb.Name] = *mb.RateLimit
		}
	}
	return m
}

func routeLimits(cfg *config.Config) map[string]config.RateLimitRule {
	m := make(map[string]config.RateLimitRule)
	for _, rt := range cfg.Routes {
		if rt.RateLimit != nil {
			m[rt.Name] = *rt.RateLimit
		}
	}
	return m
}

// cacheConfigEqual reports whether the global cache settings and route cache
// rules are unchanged so cached entries can be kept across a reload.
func cacheConfigEqual(a, b *config.Config) bool {
	if !reflect.DeepEqual(a.Cache, b.Cache) {
		return false
	}
	return reflect.DeepEqual(routeCachesCfg(a), routeCachesCfg(b))
}

func routeCachesCfg(cfg *config.Config) map[string]config.CacheRule {
	m := make(map[string]config.CacheRule)
	for _, rt := range cfg.Routes {
		if rt.Cache != nil {
			m[rt.Name] = *rt.Cache
		}
	}
	return m
}

// routesHaveLimits reports whether any route defines a rate limit rule.
func routesHaveLimits(routes []config.Route) bool {
	for _, rt := range routes {
		if rt.RateLimit != nil {
			return true
		}
	}
	return false
}

func modelsHaveLimits(services []config.ModelBackend) bool {
	for _, svc := range services {
		if svc.RateLimit != nil {
			return true
		}
	}
	return false
}

// buildRouteCaches creates a scoped cache per route whose cache rule sets an
// explicit max_size; routes without one share the global cache.
func buildRouteCaches(cfg *config.Config) *map[string]*cache.Cache {
	if !cfg.Cache.Enabled {
		return nil
	}
	var m map[string]*cache.Cache
	for _, rt := range cfg.Routes {
		if rt.Cache != nil && rt.Cache.MaxSize > 0 {
			if m == nil {
				m = make(map[string]*cache.Cache)
			}
			m[rt.Name] = cache.New(rt.Cache.MaxSize, cfg.Cache.MaxEntryBytes)
		}
	}
	if m == nil {
		return nil
	}
	return &m
}

// janitorStart launches the idle-eviction janitor for lim and tracks its
// stop function so a reload can retire it.
func (s *Server) janitorStart(lim *ratelimit.Limiter) {
	stop := lim.Janitor(15 * time.Minute)
	s.janitorMu.Lock()
	defer s.janitorMu.Unlock()
	if s.janitors == nil {
		s.janitors = make(map[*ratelimit.Limiter]func())
	}
	s.janitors[lim] = stop
}

// janitorStop stops the janitor of lim, if one is running.
func (s *Server) janitorStop(lim *ratelimit.Limiter) {
	s.janitorMu.Lock()
	defer s.janitorMu.Unlock()
	if stop, ok := s.janitors[lim]; ok {
		stop()
		delete(s.janitors, lim)
	}
}

// Reload swaps the config surgically: routing/backends are recompiled by the
// router (preserving state for surviving backends), the rate limiter and
// response cache are rebuilt only when their config actually changed, and auth
// / log level take effect through the atomic config pointer and logger.
// In-flight handlers hold a per-request config snapshot, so the swap is
// consistent for the life of each request.
func (s *Server) Reload(ncfg *config.Config) error {
	if ncfg == nil {
		return errors.New("nil config")
	}
	old := s.cfg.Load()
	if err := s.router.Reload(ncfg); err != nil {
		return err
	}

	if !limiterConfigEqual(old, ncfg) {
		lim := buildLimiter(ncfg)
		if prev := s.limiter.Swap(lim); prev != nil {
			s.janitorStop(prev)
		}
		if lim != nil {
			s.janitorStart(lim)
		}
		s.router.SetLimiter(lim)
	}

	if !cacheConfigEqual(old, ncfg) {
		s.cache.Store(buildSharedCache(ncfg))
		s.routeCaches.Store(buildRouteCaches(ncfg))
	}

	if !reflect.DeepEqual(old.ModelGateway, ncfg.ModelGateway) || !reflect.DeepEqual(old.Breaker, ncfg.Breaker) {
		var ng *gateway.Gateway
		if ncfg.ModelGateway.Enabled {
			ng = gateway.New(ncfg, s.metrics)
		}
		prev := s.modelGateway.Swap(ng)
		if prev != nil {
			prev.CloseIdleConnections()
		}
	}

	s.cfg.Store(ncfg)
	if s.log != nil {
		s.log.SetConfig(ncfg.Logging.Level, ncfg.Logging.JSON)
	}
	return nil
}

func (s *Server) registerMetrics() {
	m := s.metrics
	m.SetHelp("router_requests_total", "Total inference requests handled")
	m.SetHelp("router_errors_total", "Total upstream + local errors")
	m.SetHelp("router_upstream_status_total", "Upstream response statuses, by code")
	m.SetHelp("router_latency_seconds", "Latency of routed requests")
	m.SetHelp("router_retries_total", "Retry attempts performed")
	m.SetHelp("router_cache_hits_total", "Cache hits")
	m.SetHelp("router_rate_limited_total", "Requests rejected by rate limiter")
	m.SetHelp("router_inflight", "In-flight requests")
	m.SetHelp("router_breaker_state", "Circuit breaker state per backend (0 closed, 1 open, 2 half_open)")
	m.SetHelp("router_breaker_trips_total", "Circuit breaker open events per backend")
	m.SetHelp("router_model_requests_total", "Chess model gateway requests by backend and status class")
	m.SetHelp("router_model_overload_total", "Chess model gateway overload rejections by backend")
	m.SetHelp("router_model_in_flight", "Chess model gateway in-flight requests per backend")
	m.SetHelp("router_model_queue_depth", "Chess model gateway queue depth per backend")
	m.SetHelp("router_model_ewma_latency_seconds", "Chess model gateway EWMA latency per backend")
	m.SetHelp("router_model_queue_wait_seconds", "Chess model gateway queue wait histogram")
	m.SetHelp("router_model_inference_seconds", "Chess model gateway upstream inference histogram")
}

// Handler returns the root HTTP handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/readyz", s.handleReady)
	mux.HandleFunc("/livez", s.handleLive)
	mux.HandleFunc("/metrics", s.handleMetrics)

	mux.HandleFunc("/v1/chat/completions", s.handleInference(inferEndpoint{path: "/chat/completions", stream: true}))
	mux.HandleFunc("/v1/completions", s.handleInference(inferEndpoint{path: "/completions", stream: true}))
	mux.HandleFunc("/v1/embeddings", s.handleInference(inferEndpoint{path: "/embeddings"}))
	mux.HandleFunc("/v1/models", s.handleModels)

	// Fixed chess model gateway routes (ChessASR, Maia, Stockfish) + status.
	mux.HandleFunc("/v1/audio/transcriptions", s.handleGatewayAudio)
	mux.HandleFunc("/v1/audio/", s.handleGatewayNotFound)
	mux.HandleFunc("/v1/chess/maia/move", s.handleGatewayMaia)
	mux.HandleFunc("/v1/chess/stockfish/move", s.handleGatewayStockfish)
	mux.HandleFunc("/v1/chess", s.handleGatewayNotFound)
	mux.HandleFunc("/v1/chess/", s.handleGatewayNotFound)
	mux.HandleFunc("/v1/status", s.handleGatewayStatus)
	mux.HandleFunc("/v1/status/", s.handleGatewayNotFound)

	mux.HandleFunc("/", s.handleNotFound)

	return s.chain(mux)
}

// chain applies middleware in order.
func (s *Server) chain(h http.Handler) http.Handler {
	h = s.recoverMiddleware(h)
	h = s.logMiddleware(h)
	h = s.metricsMiddleware(h)
	h = s.requestIDMiddleware(h)
	h = s.authMiddleware(h)
	h = s.configSnapshotMiddleware(h)
	return h
}

type configCtxKey struct{}

// configSnapshotMiddleware freezes the current config pointer for the whole
// request so a concurrent reload cannot make a single request observe two
// different configurations.
func (s *Server) configSnapshotMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cfg := s.cfg.Load()
		ctx := context.WithValue(r.Context(), configCtxKey{}, cfg)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// cfgFor returns the request's frozen config snapshot, falling back to the
// current config for handlers invoked outside the middleware chain in tests.
func (s *Server) cfgFor(r *http.Request) *config.Config {
	if r != nil {
		if cfg, ok := r.Context().Value(configCtxKey{}).(*config.Config); ok && cfg != nil {
			return cfg
		}
	}
	return s.cfg.Load()
}

// Serve starts the HTTP server and blocks until shutdown. It returns once
// the server has shut down.
func (s *Server) Serve(ctx context.Context) error {
	cfg := s.cfg.Load().Server
	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    1 << 20,
	}

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return err
	}
	s.log.Info("listening", "addr", cfg.Addr)

	// Background breaker/metrics ticker.
	go s.pollTicker()

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	select {
	case <-ctx.Done():
		s.log.Info("shutdown signal received")
		shCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		s.healthy.Store(false)
		if err := srv.Shutdown(shCtx); err != nil {
			s.log.Warn("graceful shutdown failed", "err", err)
			_ = srv.Close()
			return err
		}
		s.log.Info("shutdown complete")
		return nil
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}

// pollTicker periodically updates gauges (in-flight, breaker state) and
// probes backend health endpoints.
func (s *Server) pollTicker() {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			s.metrics.SetGauge("router_inflight", float64(s.inflight.Load()))
			s.refreshBreakerGauges()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			s.router.CheckHealth(ctx)
			if g := s.currentGateway(); g != nil {
				g.CheckHealth(ctx)
				g.RefreshGauges()
			}
			cancel()
		}
	}
}

// refreshBreakerGauges publishes per-backend breaker state and trip counts.
func (s *Server) refreshBreakerGauges() {
	for _, br := range s.router.Backends() {
		st := float64(0)
		trips := float64(0)
		if br.Breaker() != nil {
			st = float64(br.Breaker().State())
			trips = float64(br.Breaker().Trips())
		}
		s.metrics.SetGauge("router_breaker_state{backend="+br.Name()+"}", st)
		s.metrics.SetGauge("router_breaker_trips_total{backend="+br.Name()+"}", trips)
	}
}

// ---- middleware ----

// requestIDMiddleware ensures each request carries a request id.
func (s *Server) requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-Id")
		if id == "" {
			id = newRequestID()
		}
		w.Header().Set("X-Request-Id", id)
		next.ServeHTTP(w, r)
	})
}

func newRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// statusWriter captures the response status and byte count for logging.
type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	w.bytes += int64(n)
	return n, err
}

// Flush forwards to the underlying ResponseWriter so SSE frames are flushed
// per frame even while the response is wrapped for logging.
func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap exposes the underlying ResponseWriter to http.ResponseController.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Hijack forwards to the underlying ResponseWriter when supported.
func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	return h.Hijack()
}

// logMiddleware logs each request with status and duration.
func (s *Server) logMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: 200}
		next.ServeHTTP(sw, r)
		kv := []any{
			"method", r.Method,
			"path", r.URL.Path,
			"status", sw.status,
			"bytes", sw.bytes,
			"duration_ms", float64(time.Since(start).Milliseconds()),
			"request_id", sw.Header().Get("X-Request-Id"),
		}
		// Model gateway handlers attach timing metadata as headers. Log only
		// the measured timings (never bodies, audio, transcripts, or FENs).
		if q := sw.Header().Get("X-Stb-Queue-Wait-Ms"); q != "" {
			kv = append(kv, "queue_wait_ms", atoiOrZero(q))
		}
		if inf := sw.Header().Get("X-Stb-Inference-Ms"); inf != "" {
			kv = append(kv, "inference_ms", atoiOrZero(inf))
		}
		if model := sw.Header().Get("X-Stb-Model"); model != "" {
			kv = append(kv, "model", model)
		}
		s.log.Info("request", kv...)
	})
}

// metricsMiddleware records request counts, latency, and in-flight.
func (s *Server) metricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		s.inflight.Add(1)
		defer s.inflight.Add(-1)
		next.ServeHTTP(w, r)
		s.metrics.Counter("router_requests_total", 1)
		s.metrics.Histogram("router_latency_seconds", metrics.DefaultLatencyBuckets(), time.Since(start).Seconds())
	})
}

// recoverMiddleware converts panics into 500s.
func (s *Server) recoverMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.log.Error("panic recovered", "err", rec, "path", r.URL.Path)
				s.metrics.Counter("router_errors_total", 1)
				http.Error(w, "internal server error", http.StatusInternalServerError)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// authMiddleware enforces bearer API keys. Auth config is read per request so
// key rotation, enable/disable, and exempt-path changes take effect on reload.
func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cfg := s.cfgFor(r).Auth
		if !cfg.Enabled {
			next.ServeHTTP(w, r)
			return
		}
		if !gatewayProtectedPath(r) {
			for _, p := range cfg.ExemptPaths {
				if p == r.URL.Path {
					next.ServeHTTP(w, r)
					return
				}
			}
		}
		token := r.Header.Get("Authorization")
		token = strings.TrimPrefix(token, "Bearer ")
		token = strings.TrimSpace(token)
		if token == "" {
			token = r.Header.Get("X-API-Key")
		}
		ok := false
		for _, k := range cfg.Keys {
			if subtle.ConstantTimeCompare([]byte(token), []byte(k)) == 1 {
				ok = true
				break
			}
		}
		if !ok {
			s.gatewayAuthError(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// ---- handlers ----

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if !s.healthy.Load() {
		http.Error(w, `{"status":"down"}`, http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprint(w, `{"status":"ok"}`)
}

// handleReady reports liveness/draining and, when configured, whether at
// least one backend is healthy.
func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if !s.healthy.Load() {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, `{"status":"draining"}`)
		return
	}
	cfg := s.cfgFor(r)
	g := s.currentGateway()
	gatewayHealthy := g != nil && cfg.ModelGateway.Enabled && g.AnyHealthy()
	if cfg.Server.RequireHealthyBackend && !s.router.AnyHealthyBackend() && !gatewayHealthy {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, `{"status":"no healthy backends"}`)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprint(w, `{"status":"ready"}`)
}

func (s *Server) handleLive(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprint(w, `{"status":"alive"}`)
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = io.WriteString(w, s.metrics.Render())
}

// body is the parsed request envelope.
type body struct {
	Model  string `json:"model"`
	Stream bool   `json:"stream"`
}

// inferRequest reads the body, extracts model + stream, and returns the raw
// bytes for forwarding.
func (s *Server) inferRequest(w http.ResponseWriter, r *http.Request) ([]byte, body, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, s.cfgFor(r).Server.MaxBodyBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "error reading request body", http.StatusBadRequest)
		return nil, body{}, false
	}
	var meta body
	if err := json.Unmarshal(raw, &meta); err != nil {
		http.Error(w, `{"error":{"message":"invalid JSON body","type":"invalid_request_error"}}`, http.StatusBadRequest)
		return nil, body{}, false
	}
	if meta.Model == "" {
		http.Error(w, `{"error":{"message":"missing required field: model","type":"invalid_request_error"}}`, http.StatusBadRequest)
		return nil, body{}, false
	}
	return raw, meta, true
}

// inferEndpoint describes one inference route for the shared handler path.
type inferEndpoint struct {
	path   string // upstream path, passed to the router
	stream bool   // whether SSE streaming is supported
}

// handleInference is the single handler path for chat/completions,
// completions, and embeddings. Cache lookup happens before rate limiting for
// every endpoint; outcomes are recorded through one observer.
func (s *Server) handleInference(ep inferEndpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw, meta, ok := s.inferRequest(w, r)
		if !ok {
			return
		}
		if !ep.stream {
			meta.Stream = false
		}
		rt := s.routeForModel(meta.Model)

		// Cache lookup before rate limiting: cache hits are free.
		if !meta.Stream {
			if cached, hit := s.tryCacheGet(rt, meta.Model, ep.path, raw); hit {
				s.writeCached(w, cached)
				return
			}
		}
		if !s.applyRateLimit(w, r, meta.Model) {
			return
		}
		header := r.Header.Clone()
		if meta.Stream {
			s.streamInfer(w, r, ep.path, meta.Model, raw, header)
			return
		}
		s.syncInfer(w, r, ep.path, meta.Model, raw, header)
	}
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	// The router does not own model catalogs; return a summary from the
	// configured routes and backends.
	type modelEntry struct {
		ID       string   `json:"id"`
		Object   string   `json:"object"`
		Backends []string `json:"backends"`
	}
	var list []modelEntry
	seen := map[string]bool{}
	for _, rt := range s.cfgFor(r).Routes {
		for _, m := range rt.Models {
			seen[m] = true
		}
	}
	// Enumerate configured models from routes.
	for model := range seen {
		entry := modelEntry{ID: model, Object: "model"}
		// attach backend names of the route
		if info := s.router.Route(model); info != nil {
			entry.Backends = append(entry.Backends, info.Backends()...)
		}
		list = append(list, entry)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": list})
}

func (s *Server) handleNotFound(w http.ResponseWriter, r *http.Request) {
	http.NotFound(w, r)
}

// applyRateLimit checks global + route limits and rejects if exceeded.
func (s *Server) applyRateLimit(w http.ResponseWriter, r *http.Request, model string) bool {
	lim := s.limiter.Load()
	if lim == nil {
		return true
	}
	cfg := s.cfgFor(r)
	rt := s.routeForModel(model)
	keys := cfg.RateLimit.Keys
	if len(keys) == 0 {
		keys = []string{"ip", "tenant", "model"}
	}

	check := func(rule string, kvs []string) bool {
		key := strings.Join(kvs, "\x1f")
		res := lim.Allow(rule, key)
		if !res.Allowed {
			s.metrics.Counter("router_rate_limited_total", 1)
			w.Header().Set("Retry-After", fmt.Sprintf("%d", int(res.RetryAfter.Seconds())+1))
			w.Header().Set("X-RateLimit-Limit", fmt.Sprintf("%.0f", res.Limit))
			http.Error(w, `{"error":{"message":"rate limit exceeded","type":"rate_limit_error"}}`, http.StatusTooManyRequests)
			return false
		}
		return true
	}

	// Build dimension values.
	var ip, tenant, modelV string
	ip = clientIP(r, cfg)
	tenant = r.Header.Get("X-Tenant-ID")
	modelV = model
	keyHash := apiKeyHash(r)

	buildKey := func(dimensions []string) []string {
		kvs := make([]string, 0, len(dimensions))
		for _, k := range dimensions {
			switch k {
			case "ip":
				kvs = append(kvs, "ip:"+ip)
			case "tenant":
				kvs = append(kvs, "tenant:"+tenant)
			case "model":
				kvs = append(kvs, "model:"+modelV)
			case "key":
				kvs = append(kvs, "key:"+keyHash)
			}
		}
		return kvs
	}

	// Global rule.
	if cfg.RateLimit.Enabled {
		if !check("global", buildKey(keys)) {
			return false
		}
	}
	// Route rule.
	if rt != nil && rt.Cfg().RateLimit != nil {
		rkeys := rt.Cfg().RateLimit.Keys
		if len(rkeys) == 0 {
			rkeys = keys
		}
		if !check("route:"+rt.Cfg().Name, buildKey(rkeys)) {
			return false
		}
	}
	return true
}

// apiKeyHash returns a short non-reversible fingerprint of the caller's API
// key for rate-limit keying. The raw secret is never used as a map key.
func apiKeyHash(r *http.Request) string {
	token := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	if token == "" {
		token = strings.TrimSpace(r.Header.Get("X-API-Key"))
	}
	if token == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:8])
}

func atoiOrZero(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0
	}
	return n
}

func clientIP(r *http.Request, cfg *config.Config) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	if !isTrustedProxy(host, cfg.Server.TrustedProxies) {
		return host
	}
	if cf := strings.TrimSpace(r.Header.Get("CF-Connecting-IP")); cf != "" {
		if ip := net.ParseIP(cf); ip != nil {
			return ip.String()
		}
	}
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		first := xff
		if i := strings.IndexByte(xff, ','); i >= 0 {
			first = xff[:i]
		}
		first = strings.TrimSpace(first)
		if ip := net.ParseIP(first); ip != nil {
			return ip.String()
		}
	}
	return host
}

func isTrustedProxy(host string, trusted []string) bool {
	ip := net.ParseIP(host)
	if ip == nil || len(trusted) == 0 {
		return false
	}
	for _, entry := range trusted {
		if strings.Contains(entry, "/") {
			if _, n, err := net.ParseCIDR(entry); err == nil && n.Contains(ip) {
				return true
			}
		} else if tip := net.ParseIP(entry); tip != nil && tip.Equal(ip) {
			return true
		}
	}
	return false
}

// routeForModel returns the route for a model, or the catch-all.
func (s *Server) routeForModel(model string) *router.RouteInfo {
	return s.router.Route(model)
}

// cacheFor returns the cache serving a route's cache rule: a route-scoped
// cache when the rule sets max_size, otherwise the shared cache.
func (s *Server) cacheFor(rt *router.RouteInfo) *cache.Cache {
	if rt == nil || rt.Cfg().Cache == nil {
		return nil
	}
	if rt.Cfg().Cache.MaxSize > 0 {
		if rcs := s.routeCaches.Load(); rcs != nil {
			return (*rcs)[rt.Name()]
		}
		return nil
	}
	return s.cache.Load()
}

// tryCacheGet looks up the cache key for a request.
func (s *Server) tryCacheGet(rt *router.RouteInfo, model, endpoint string, raw []byte) (*cache.Item, bool) {
	c := s.cacheFor(rt)
	if c == nil {
		return nil, false
	}
	crule := rt.Cfg().Cache
	key := s.cacheKey(model, endpoint, raw, cacheMatchBody(crule))
	it, ok := c.Get(key)
	if ok {
		s.metrics.Counter("router_cache_hits_total", 1)
	}
	return it, ok
}

// cacheMatchBody reports whether a route's cache key includes the request
// body. MatchBody defaults to true; a nil rule means no caching at all.
func cacheMatchBody(crule *config.CacheRule) bool {
	if crule == nil || crule.MatchBody == nil {
		return true
	}
	return *crule.MatchBody
}

func (s *Server) cacheKey(model, endpoint string, raw []byte, matchBody bool) string {
	h := sha256.New()
	io.WriteString(h, model+"\x00"+endpoint+"\x00")
	if matchBody {
		h.Write(raw)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// storeCache puts a successful non-streaming response into the cache.
func (s *Server) storeCache(rt *router.RouteInfo, model, endpoint string, raw []byte, res *provider.Result) {
	if rt == nil || rt.Cfg().Cache == nil {
		return
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return // never cache error responses
	}
	c := s.cacheFor(rt)
	if c == nil {
		return
	}
	crule := rt.Cfg().Cache
	key := s.cacheKey(model, endpoint, raw, cacheMatchBody(crule))
	c.Set(key, res.Body, res.StatusCode, res.Header, crule.TTL)
}

// writeCached writes a cached response back to the client.
func (s *Server) writeCached(w http.ResponseWriter, it *cache.Item) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("X-Cache", "HIT")
	for k, vs := range it.Headers {
		if k == "Content-Type" || k == "Content-Length" || strings.HasPrefix(k, "X-") {
			continue
		}
		for _, v := range vs {
			h.Add(k, v)
		}
	}
	w.WriteHeader(it.Status)
	_, _ = w.Write(it.Body)
}

// recordOutcome is the single outcome observer: it counts upstream statuses
// and errors consistently across sync, stream, and cached paths.
func (s *Server) recordOutcome(status int) {
	if status > 0 {
		s.metrics.Counter(fmt.Sprintf("router_upstream_status_total{code=%d}", status), 1)
	}
	if status >= 400 {
		s.metrics.Counter("router_errors_total", 1)
	}
}

func (s *Server) recordError() {
	s.metrics.Counter("router_errors_total", 1)
}

// syncInfer executes a non-streaming routed request.
func (s *Server) syncInfer(w http.ResponseWriter, r *http.Request, endpoint, model string, raw []byte, header http.Header) {
	out, err := s.router.Execute(r.Context(), model, endpoint, raw, header)
	if err != nil {
		if out != nil && out.StatusCode >= 400 && out.Result != nil {
			s.recordOutcome(out.Result.StatusCode)
			s.writeUpstreamError(w, out.StatusCode, out.FinalError, out.Result)
			return
		}
		s.recordError()
		s.writeUpstreamError(w, http.StatusBadGateway, err, nil)
		return
	}
	s.recordOutcome(out.Result.StatusCode)
	if rt := s.routeForModel(model); rt != nil && !out.FromCache {
		s.storeCache(rt, model, endpoint, raw, out.Result)
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("X-Backend", out.Backend)
	if loc := out.Result.Header.Get("Location"); loc != "" {
		h.Set("Location", loc)
	}
	if rt := s.routeForModel(model); rt != nil {
		h.Set("X-Route-Name", rt.Cfg().Name)
	}
	w.WriteHeader(out.Result.StatusCode)
	_, _ = w.Write(out.Result.Body)
}

// writeUpstreamError copies an upstream error response (or synthesizes one).
func (s *Server) writeUpstreamError(w http.ResponseWriter, code int, err error, res *provider.Result) {
	msg := "upstream error"
	if err != nil {
		msg = err.Error()
	}
	body := []byte(`{"error":{"message":` + jsonString(msg) + `,"type":"upstream_error"}}`)
	if res != nil && len(res.Body) > 0 {
		// Preserve the upstream error body when present.
		var probe map[string]any
		if json.Unmarshal(res.Body, &probe) == nil {
			body = res.Body
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(body)
}

func jsonString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// writeStreamError writes an error response for a failed stream.
func (s *Server) writeStreamError(w http.ResponseWriter, code int, err error) {
	msg := "upstream stream error"
	if err != nil {
		msg = err.Error()
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(code)
	// Still emit an SSE error frame so streaming clients are not left hanging.
	fmt.Fprintf(w, "event: error\ndata: %s\n\n", jsonString(msg))
}

// streamInfer streams a routed response to the client as SSE.
func (s *Server) streamInfer(w http.ResponseWriter, r *http.Request, endpoint, model string, raw []byte, header http.Header) {
	out, err := s.router.Stream(r.Context(), model, endpoint, raw, header)
	if err != nil || (out != nil && out.Error != nil) {
		if out != nil && out.Status >= 400 {
			s.recordOutcome(out.Status)
		} else {
			if out != nil {
				s.recordOutcome(out.Status)
			}
			s.recordError()
		}
		if out != nil && out.Status >= 400 {
			s.writeStreamError(w, out.Status, out.Error)
			return
		}
		s.writeUpstreamError(w, http.StatusBadGateway, err, nil)
		return
	}
	s.recordOutcome(out.Status)
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Backend", out.Backend)
	// Flush headers so the client sees the 200 + stream start.
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
	br := bufio.NewReader(out.Stream.Body)
	defer out.Stream.Body.Close()

	// Relay SSE frames, tracking client disconnects so the upstream body is
	// drained/cancelled promptly.
	buf := make([]byte, 32*1024)
	for {
		n, err := br.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				break // client gone
			}
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
		}
		if err != nil {
			break
		}
	}
}

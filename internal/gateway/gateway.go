// Package gateway implements the fixed, allowlisted chess model gateway:
// bounded concurrency and queueing per model service, health gating,
// circuit breaking, overload/latency metadata, and the authenticated status
// snapshot consumed by Chesstatic's fallback prompt logic.
package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"inference_router/internal/config"
	"inference_router/internal/metrics"
	"inference_router/internal/resilience"
)

// Logical route/model header identifiers.
const (
	ModelChessASR  = "chess-asr-v1"
	ModelMaia      = "maia"
	ModelStockfish = "stockfish"

	overloadWindow = 2 * time.Second
)

// Error kinds in the public model gateway error contract.
const (
	KindOverloaded     = "overloaded"
	KindRateLimited    = "rate_limited"
	KindUnavailable    = "unavailable"
	KindTimeout        = "timeout"
	KindInvalidRequest = "invalid_request"
	KindTooLarge       = "too_large"
)

// Error is a public, safe model-gateway failure.
type Error struct {
	Kind       string
	Message    string
	Status     int
	RetryAfter time.Duration
	Meta       Meta
}

func (e *Error) Error() string { return e.Kind + ": " + e.Message }

// Meta is the observation snapshot emitted as X-Stb-* response headers and
// embedded in /v1/status.
type Meta struct {
	QueueWait  time.Duration
	Inference  time.Duration
	QueueDepth int
	Load       string
	Circuit    string
}

type waiter struct {
	ch      chan struct{}
	granted bool
}

// Service is one plain-HTTP chess model service with bounded concurrency,
// a bounded FIFO queue, health state, and a circuit breaker.
type Service struct {
	name        string
	model       string
	cfg         config.ModelBackend
	client      *http.Client
	brk         *resilience.Breaker
	slowLatency time.Duration
	metrics     *metrics.Registry

	mu       sync.Mutex
	inFlight int
	queue    []*waiter

	healthy      atomic.Bool
	lastOverload atomic.Int64
	lastSuccess  atomic.Int64
	lastError    atomic.Int64
}

func newService(bc config.ModelBackend, model string, cfg *config.Config, m *metrics.Registry) *Service {
	tr := &http.Transport{
		MaxIdleConns:        16,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     60 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second,
		Proxy:               http.ProxyFromEnvironment,
	}
	s := &Service{
		name:  bc.Name,
		model: model,
		cfg:   bc,
		client: &http.Client{
			Transport: tr,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		slowLatency: cfg.ModelGateway.SlowLatency,
		metrics:     m,
	}
	if cfg.Breaker.Enabled {
		s.brk = resilience.NewBreaker(resilience.Config{
			Window:           cfg.Breaker.Window,
			FailureThreshold: cfg.Breaker.FailureThreshold,
			FailureRate:      cfg.Breaker.FailureRate,
			MinSamples:       cfg.Breaker.MinSamples,
			Cooldown:         cfg.Breaker.Cooldown,
			HalfOpenMax:      cfg.Breaker.HalfOpenMax,
			SuccessThreshold: cfg.Breaker.SuccessThreshold,
			SlowLatency:      cfg.Breaker.SlowLatency,
		})
	}
	s.healthy.Store(true)
	return s
}

// Name returns the configured service/backend name.
func (s *Service) Name() string { return s.name }

// ModelID returns the public X-Stb-Model identifier.
func (s *Service) ModelID() string { return s.model }

// MaxBodyBytes returns the configured request body cap.
func (s *Service) MaxBodyBytes() int64 { return s.cfg.MaxBodyBytes }

// CloseIdleConnections releases pooled idle upstream connections.
func (s *Service) CloseIdleConnections() {
	if s.client != nil {
		s.client.CloseIdleConnections()
	}
}

// Gateway groups the three chess model services and policy settings.
type Gateway struct {
	services    map[string]*Service
	chessasr    *Service
	maia        *Service
	stockfish   *Service
	maiaBots    map[string]bool
	maxFenLen   int
	slowLatency time.Duration
	metrics     *metrics.Registry
}

// New builds the gateway from a validated config.
func New(cfg *config.Config, m *metrics.Registry) *Gateway {
	mg := &cfg.ModelGateway
	g := &Gateway{
		services:    make(map[string]*Service, len(mg.Services)),
		maiaBots:    make(map[string]bool, len(mg.MaiaBots)),
		maxFenLen:   mg.MaxFenLength,
		slowLatency: mg.SlowLatency,
		metrics:     m,
	}
	models := map[string]string{
		mg.ChessASRBackend:  ModelChessASR,
		mg.MaiaBackend:      ModelMaia,
		mg.StockfishBackend: ModelStockfish,
	}
	for _, bc := range mg.Services {
		s := newService(bc, models[bc.Name], cfg, m)
		g.services[bc.Name] = s
	}
	g.chessasr = g.services[mg.ChessASRBackend]
	g.maia = g.services[mg.MaiaBackend]
	g.stockfish = g.services[mg.StockfishBackend]
	for _, bot := range mg.MaiaBots {
		g.maiaBots[bot] = true
	}
	return g
}

// ChessASR returns the configured ChessASR service.
func (g *Gateway) ChessASR() *Service { return g.chessasr }

// Maia returns the configured Maia service.
func (g *Gateway) Maia() *Service { return g.maia }

// Stockfish returns the configured Stockfish service.
func (g *Gateway) Stockfish() *Service { return g.stockfish }

// AllowsMaiaBot reports whether bot is in the configured allowlist.
func (g *Gateway) AllowsMaiaBot(bot string) bool { return g.maiaBots[bot] }

// MaxFenLength returns the configured FEN length cap.
func (g *Gateway) MaxFenLength() int { return g.maxFenLen }

// Services returns all configured services (map copy not needed; immutable).
func (g *Gateway) Services() map[string]*Service { return g.services }

// CloseIdleConnections closes idle upstream connections for every service.
func (g *Gateway) CloseIdleConnections() {
	for _, s := range g.services {
		s.CloseIdleConnections()
	}
}

// RefreshGauges publishes queue/in-flight/EWMA gauges for all services.
func (g *Gateway) RefreshGauges() {
	for _, s := range g.services {
		s.updateGauges()
	}
}

// AnyHealthy reports whether at least one configured model service is
// currently healthy. With no services configured it returns false.
func (g *Gateway) AnyHealthy() bool {
	if g == nil {
		return false
	}
	for _, s := range g.services {
		if s.healthy.Load() {
			return true
		}
	}
	return false
}

// CheckHealth probes every service concurrently. Health probes never take a
// concurrency slot or feed model load.
func (g *Gateway) CheckHealth(ctx context.Context) {
	var wg sync.WaitGroup
	for _, s := range g.services {
		wg.Add(1)
		go func(s *Service) {
			defer wg.Done()
			s.checkHealth(ctx)
		}(s)
	}
	wg.Wait()
}

// StatusBackend is the public status shape for one model service.
type StatusBackend struct {
	Model         string  `json:"model"`
	Healthy       bool    `json:"healthy"`
	InFlight      int     `json:"in_flight"`
	Capacity      int     `json:"capacity"`
	QueueDepth    int     `json:"queue_depth"`
	QueueMax      int     `json:"queue_max"`
	EWMALatencyMs int64   `json:"ewma_latency_ms"`
	CircuitState  string  `json:"circuit_state"`
	Load          string  `json:"load,omitempty"`
	LastSuccessAt *string `json:"last_success_at"`
	LastErrorAt   *string `json:"last_error_at"`
}

// Status is the authenticated /v1/status document.
type Status struct {
	Version  string                   `json:"version"`
	Load     string                   `json:"load"`
	Backends map[string]StatusBackend `json:"backends"`
}

// Snapshot builds a cheap, non-blocking status snapshot.
func (g *Gateway) Snapshot(version string) Status {
	st := Status{
		Version:  version,
		Load:     "ok",
		Backends: make(map[string]StatusBackend, len(g.services)),
	}
	for name, s := range g.services {
		snap := s.Status()
		st.Backends[name] = snap
		if loadRank(snap.Load) > loadRank(st.Load) {
			st.Load = snap.Load
		}
	}
	return st
}

func loadRank(load string) int {
	switch load {
	case "overloaded":
		return 2
	case "busy":
		return 1
	default:
		return 0
	}
}

// Status returns this service's status snapshot.
func (s *Service) Status() StatusBackend {
	s.mu.Lock()
	inFlight := s.inFlight
	queueDepth := len(s.queue)
	s.mu.Unlock()
	return StatusBackend{
		Model:         s.model,
		Healthy:       s.healthy.Load(),
		InFlight:      inFlight,
		Capacity:      s.cfg.Capacity,
		QueueDepth:    queueDepth,
		QueueMax:      s.cfg.MaxQueue,
		EWMALatencyMs: s.latencyMs(),
		CircuitState:  s.circuitState(),
		Load:          s.loadFor(inFlight, queueDepth),
		LastSuccessAt: formatTime(s.lastSuccess.Load()),
		LastErrorAt:   formatTime(s.lastError.Load()),
	}
}

func formatTime(ns int64) *string {
	if ns <= 0 {
		return nil
	}
	v := time.Unix(0, ns).UTC().Format(time.RFC3339)
	return &v
}

func (s *Service) latencyMs() int64 {
	if s.brk == nil {
		return 0
	}
	return s.brk.Latency().Milliseconds()
}

func (s *Service) circuitState() string {
	if s.brk == nil {
		return resilience.StateClosed.String()
	}
	return s.brk.State().String()
}

// Meta returns the current observation snapshot.
func (s *Service) Meta() Meta {
	s.mu.Lock()
	inFlight := s.inFlight
	queueDepth := len(s.queue)
	s.mu.Unlock()
	return Meta{
		QueueDepth: queueDepth,
		Load:       s.loadFor(inFlight, queueDepth),
		Circuit:    s.circuitState(),
	}
}

func (s *Service) loadFor(inFlight, queueDepth int) string {
	if !s.healthy.Load() {
		return "overloaded"
	}
	if s.brk != nil && s.brk.State() == resilience.StateOpen {
		return "overloaded"
	}
	if s.recentOverload() {
		return "overloaded"
	}
	if s.brk != nil && s.brk.State() == resilience.StateHalfOpen {
		return "busy"
	}
	if inFlight >= s.cfg.Capacity {
		if s.cfg.MaxQueue <= 0 || queueDepth >= s.cfg.MaxQueue {
			return "overloaded"
		}
		return "busy"
	}
	if queueDepth > 0 {
		return "busy"
	}
	if s.slowLatency > 0 && s.brk != nil && s.brk.Latency() > s.slowLatency {
		return "busy"
	}
	return "ok"
}

func (s *Service) recentOverload() bool {
	last := s.lastOverload.Load()
	return last > 0 && time.Now().UnixNano()-last < int64(overloadWindow)
}

func (s *Service) markOverload() {
	s.lastOverload.Store(time.Now().UnixNano())
	if s.metrics != nil {
		s.metrics.Counter(fmt.Sprintf("router_model_overload_total{backend=%s}", strconv.Quote(s.name)), 1)
	}
}

func (s *Service) metaAfter(wait, inference time.Duration) Meta {
	m := s.Meta()
	m.QueueWait = wait
	m.Inference = inference
	return m
}

func (s *Service) updateGauges() {
	if s.metrics == nil {
		return
	}
	s.mu.Lock()
	inFlight := s.inFlight
	queueDepth := len(s.queue)
	s.mu.Unlock()
	s.metrics.SetGauge(fmt.Sprintf("router_model_in_flight{backend=%s}", strconv.Quote(s.name)), float64(inFlight))
	s.metrics.SetGauge(fmt.Sprintf("router_model_queue_depth{backend=%s}", strconv.Quote(s.name)), float64(queueDepth))
	s.metrics.SetGauge(fmt.Sprintf("router_model_ewma_latency_seconds{backend=%s}", strconv.Quote(s.name)), float64(s.latencyMs())/1000)
}

// acquire books a concurrency slot or waits in the bounded queue.
// It returns (queueWait, queueDepth, gatewayErr, ctxErr).
func (s *Service) acquire(ctx context.Context) (time.Duration, int, *Error, error) {
	start := time.Now()
	s.mu.Lock()
	if s.inFlight < s.cfg.Capacity {
		s.inFlight++
		qd := len(s.queue)
		s.mu.Unlock()
		s.updateGauges()
		return 0, qd, nil, nil
	}
	if len(s.queue) >= s.cfg.MaxQueue {
		qd := len(s.queue)
		s.mu.Unlock()
		s.markOverload()
		return time.Since(start), qd, &Error{
			Kind: KindOverloaded, Message: "model is overloaded", Status: http.StatusServiceUnavailable, RetryAfter: time.Second,
		}, nil
	}
	w := &waiter{ch: make(chan struct{})}
	s.queue = append(s.queue, w)
	s.mu.Unlock()
	s.updateGauges()

	timeout := s.cfg.QueueTimeout
	if timeout <= 0 {
		timeout = time.Second
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-w.ch:
		wait := time.Since(start)
		s.mu.Lock()
		qd := len(s.queue)
		s.mu.Unlock()
		s.updateGauges()
		return wait, qd, nil, nil
	case <-timer.C:
	case <-ctx.Done():
	}

	wait := time.Since(start)
	s.mu.Lock()
	if w.granted {
		// A slot was handed to us while we raced with the timeout/cancel.
		s.releaseLocked()
		s.mu.Unlock()
		s.updateGauges()
		if ctx.Err() != nil {
			return wait, 0, nil, ctx.Err()
		}
		s.markOverload()
		return wait, 0, &Error{
			Kind: KindOverloaded, Message: "model is overloaded", Status: http.StatusServiceUnavailable, RetryAfter: time.Second,
		}, nil
	}
	removed := false
	for i, x := range s.queue {
		if x == w {
			s.queue = append(s.queue[:i], s.queue[i+1:]...)
			removed = true
			break
		}
	}
	qd := len(s.queue)
	s.mu.Unlock()
	if removed {
		s.updateGauges()
	}
	if ctx.Err() != nil {
		return wait, qd, nil, ctx.Err()
	}
	s.markOverload()
	return wait, qd, &Error{
		Kind: KindOverloaded, Message: "model queue wait timed out", Status: http.StatusServiceUnavailable, RetryAfter: time.Second,
	}, nil
}

func (s *Service) release() {
	s.mu.Lock()
	s.releaseLocked()
	s.mu.Unlock()
	s.updateGauges()
}

// releaseLocked returns a slot or hands it directly to the next waiter.
// Caller must hold s.mu.
func (s *Service) releaseLocked() {
	if len(s.queue) > 0 {
		w := s.queue[0]
		s.queue = s.queue[1:]
		w.granted = true
		close(w.ch)
		return
	}
	if s.inFlight > 0 {
		s.inFlight--
	}
}

// Response is a successful (2xx) upstream model response.
type Response struct {
	StatusCode int
	Header     http.Header
	Body       []byte
	Meta       Meta
}

// Do executes one fixed-path POST against the service. It never retries the
// request after it may have reached the model. A non-nil ordinary error means
// the caller context was cancelled; *Error is the public model failure.
func (s *Service) Do(ctx context.Context, path, contentType string, body []byte, requestID string, maxResponse int64) (*Response, *Error, error) {
	if !s.healthy.Load() {
		m := s.Meta()
		m.Load = "overloaded"
		return nil, &Error{Kind: KindUnavailable, Message: "model unavailable", Status: http.StatusServiceUnavailable, RetryAfter: time.Second, Meta: m}, nil
	}
	if s.brk != nil {
		if err := s.brk.Allow(); errors.Is(err, resilience.ErrOpen) {
			m := s.Meta()
			m.Load = "overloaded"
			return nil, &Error{Kind: KindUnavailable, Message: "model unavailable", Status: http.StatusServiceUnavailable, RetryAfter: time.Second, Meta: m}, nil
		}
	}

	wait, qd, gerr, cerr := s.acquire(ctx)
	if cerr != nil {
		return nil, nil, cerr
	}
	if s.metrics != nil && (wait > 0 || gerr == nil) {
		s.metrics.Histogram("router_model_queue_wait_seconds", metrics.DefaultLatencyBuckets(), wait.Seconds())
	}
	if gerr != nil {
		msg := s.Meta()
		msg.QueueWait = wait
		msg.QueueDepth = qd
		msg.Load = "overloaded"
		gerr.Meta = msg
		s.recordRequest(gerr.Status, gerr.Meta)
		return nil, gerr, nil
	}

	released := false
	release := func() {
		if !released {
			s.release()
			released = true
		}
	}
	defer release()

	callCtx, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	defer cancel()
	u := strings.TrimRight(s.cfg.BaseURL, "/") + "/" + strings.TrimLeft(path, "/")
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		release()
		s.recordFailure()
		e := &Error{Kind: KindUnavailable, Message: "model unavailable", Status: http.StatusServiceUnavailable, RetryAfter: time.Second, Meta: s.metaAfter(wait, 0)}
		s.recordRequest(e.Status, e.Meta)
		return nil, e, nil
	}
	req.Header.Set("Content-Type", contentType)
	for k, v := range s.cfg.Headers {
		req.Header.Set(k, v)
	}
	if requestID != "" {
		req.Header.Set("X-Request-Id", requestID)
	}

	start := time.Now()
	resp, err := s.client.Do(req)
	if err != nil {
		inf := time.Since(start)
		release()
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		if isTimeoutErr(err, callCtx) {
			s.recordFailure()
			e := &Error{Kind: KindTimeout, Message: "model timed out", Status: http.StatusGatewayTimeout, RetryAfter: time.Second, Meta: s.metaAfter(wait, inf)}
			s.recordRequest(e.Status, e.Meta)
			return nil, e, nil
		}
		s.recordFailure()
		e := &Error{Kind: KindUnavailable, Message: "model unavailable", Status: http.StatusServiceUnavailable, RetryAfter: time.Second, Meta: s.metaAfter(wait, inf)}
		s.recordRequest(e.Status, e.Meta)
		return nil, e, nil
	}
	defer resp.Body.Close()
	if maxResponse <= 0 {
		maxResponse = 1 << 20
	}
	data, rerr := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	inf := time.Since(start)
	release()
	if rerr != nil {
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		if isTimeoutErr(rerr, callCtx) {
			s.recordFailure()
			e := &Error{Kind: KindTimeout, Message: "model timed out", Status: http.StatusGatewayTimeout, RetryAfter: time.Second, Meta: s.metaAfter(wait, inf)}
			s.recordRequest(e.Status, e.Meta)
			return nil, e, nil
		}
		s.recordFailure()
		e := &Error{Kind: KindUnavailable, Message: "model unavailable", Status: http.StatusServiceUnavailable, RetryAfter: time.Second, Meta: s.metaAfter(wait, inf)}
		s.recordRequest(e.Status, e.Meta)
		return nil, e, nil
	}
	if int64(len(data)) > maxResponse {
		s.recordFailure()
		e := &Error{Kind: KindUnavailable, Message: "model response too large", Status: http.StatusBadGateway, RetryAfter: time.Second, Meta: s.metaAfter(wait, inf)}
		s.recordRequest(e.Status, e.Meta)
		return nil, e, nil
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		s.recordSuccess(inf)
		meta := s.metaAfter(wait, inf)
		s.recordRequest(resp.StatusCode, meta)
		return &Response{StatusCode: resp.StatusCode, Header: resp.Header, Body: data, Meta: meta}, nil, nil
	}

	// Non-2xx upstream: map to a safe public error, never echo the body.
	attributable := isAttributableStatus(resp.StatusCode)
	if attributable {
		s.recordFailure()
	}
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
		s.markOverload()
	}
	e := mapUpstreamError(resp.StatusCode)
	e.Meta = s.metaAfter(wait, inf)
	s.recordRequest(e.Status, e.Meta)
	return nil, e, nil
}

func isAttributableStatus(code int) bool {
	return code == http.StatusRequestTimeout || code == http.StatusTooManyRequests ||
		code == http.StatusGatewayTimeout || (code >= 500 && code <= 599)
}

func mapUpstreamError(code int) *Error {
	switch {
	case code == http.StatusBadRequest || code == http.StatusUnprocessableEntity:
		return &Error{Kind: KindInvalidRequest, Message: "model rejected request", Status: http.StatusBadRequest}
	case code == http.StatusRequestEntityTooLarge:
		return &Error{Kind: KindTooLarge, Message: "request too large", Status: http.StatusRequestEntityTooLarge}
	case code == http.StatusUnsupportedMediaType:
		return &Error{Kind: KindInvalidRequest, Message: "unsupported media type", Status: http.StatusUnsupportedMediaType}
	case code == http.StatusRequestTimeout || code == http.StatusGatewayTimeout:
		return &Error{Kind: KindTimeout, Message: "model timed out", Status: http.StatusGatewayTimeout, RetryAfter: time.Second}
	case code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable:
		return &Error{Kind: KindOverloaded, Message: "model is overloaded", Status: http.StatusServiceUnavailable, RetryAfter: time.Second}
	default:
		return &Error{Kind: KindUnavailable, Message: "model unavailable", Status: http.StatusServiceUnavailable, RetryAfter: time.Second}
	}
}

func isTimeoutErr(err error, ctx context.Context) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func (s *Service) recordSuccess(latency time.Duration) {
	if s.brk != nil {
		s.brk.Success(latency)
	}
	s.lastSuccess.Store(time.Now().UnixNano())
	s.updateGauges()
}

func (s *Service) recordFailure() {
	if s.brk != nil {
		s.brk.Failure()
	}
	s.lastError.Store(time.Now().UnixNano())
	s.updateGauges()
}

func statusGroup(code int) string {
	switch {
	case code >= 200 && code < 300:
		return "2xx"
	case code >= 400 && code < 500:
		return "4xx"
	case code >= 500 && code < 600:
		return "5xx"
	default:
		return "other"
	}
}

func (s *Service) recordRequest(code int, m Meta) {
	if s.metrics == nil {
		return
	}
	s.metrics.Counter(fmt.Sprintf("router_model_requests_total{backend=%s,code=%s}", strconv.Quote(s.name), strconv.Quote(statusGroup(code))), 1)
	if code >= 400 {
		s.metrics.Counter("router_errors_total", 1)
	}
	s.metrics.Histogram("router_model_inference_seconds", metrics.DefaultLatencyBuckets(), m.Inference.Seconds())
}

func (s *Service) checkHealth(ctx context.Context) {
	if strings.EqualFold(s.cfg.HealthCheck, "off") || s.cfg.HealthPath == "" {
		s.healthy.Store(true)
		return
	}
	hctx, cancel := context.WithTimeout(ctx, s.cfg.HealthTimeout)
	defer cancel()
	u := strings.TrimRight(s.cfg.BaseURL, "/") + "/" + strings.TrimLeft(s.cfg.HealthPath, "/")
	req, err := http.NewRequestWithContext(hctx, http.MethodGet, u, nil)
	if err != nil {
		s.healthy.Store(false)
		s.lastError.Store(time.Now().UnixNano())
		return
	}
	for k, v := range s.cfg.Headers {
		req.Header.Set(k, v)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		s.healthy.Store(false)
		s.lastError.Store(time.Now().UnixNano())
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		s.healthy.Store(true)
	} else {
		s.healthy.Store(false)
		s.lastError.Store(time.Now().UnixNano())
	}
}

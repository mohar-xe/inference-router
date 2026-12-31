// Package router is the core of the inference router: it resolves a request
// to a route, selects backends by strategy, applies circuit breakers, and
// drives retry + failover until a backend answers or the budget is exhausted.
package router

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"inference_router/internal/config"
	"inference_router/internal/metrics"
	"inference_router/internal/provider"
	"inference_router/internal/ratelimit"
	"inference_router/internal/resilience"
)

// Outcome is a completed non-streaming routed request.
type Outcome struct {
	Backend    string
	Protocol   config.Protocol
	Result     *provider.Result
	Attempts   int
	FromCache  bool
	FinalError error
	StatusCode int
}

// StreamOutcome is a completed streaming routed request.
type StreamOutcome struct {
	Backend  string
	Protocol config.Protocol
	Stream   *provider.Stream
	Attempts int
	Status   int
	Error    error
}

// Router holds the compiled runtime view of a config.
type Router struct {
	cfg     *config.Config
	limiter RouterLimiter
	metrics *metrics.Registry

	mu       sync.RWMutex
	backends map[string]*backendRuntime
	routes   []*routeRuntime
	policy   *policy
}

// backendRuntime is the runtime state for one backend.
type backendRuntime struct {
	cfg     config.Backend
	client  *provider.Backend
	breaker *resilience.Breaker

	healthy       atomic.Bool  // last health-check result; true until checked
	cooldownUntil atomic.Int64 // unixnano until the backend is parked after a failure
}

// park suspends the backend for d after a failed attempt (retry.backend_cooldown).
func (br *backendRuntime) park(d time.Duration) {
	br.cooldownUntil.Store(time.Now().Add(d).UnixNano())
}

// cooledDown reports whether the backend is currently parked.
func (br *backendRuntime) cooledDown() bool {
	return br.cooldownUntil.Load() > time.Now().UnixNano()
}

// routeRuntime is the compiled form of a route.
type routeRuntime struct {
	cfg      config.Route
	backends []*backendRuntime
}

// policy bundles the effective cross-cutting policies for a request.
type policy struct {
	retryMax     int
	backoffBase  time.Duration
	maxBackoff   time.Duration
	retryOnTo    bool
	extraRetry   map[int]bool
	cooldown     time.Duration
	maxBodyBytes int64
}

// RouterLimiter is the subset of the rate limiter the router needs.
type RouterLimiter interface {
	Allow(rule, key string) ratelimit.Result
}

// New compiles a config into a Router.
func newBreakerFromConfig(bc config.Breaker) *resilience.Breaker {
	if !bc.Enabled {
		return nil
	}
	return resilience.NewBreaker(resilience.Config{
		Window:           bc.Window,
		FailureThreshold: bc.FailureThreshold,
		FailureRate:      bc.FailureRate,
		MinSamples:       bc.MinSamples,
		Cooldown:         bc.Cooldown,
		HalfOpenMax:      bc.HalfOpenMax,
		SuccessThreshold: bc.SuccessThreshold,
		SlowLatency:      bc.SlowLatency,
	})
}

func newProviderClient(bc config.Backend) *provider.Backend {
	return provider.NewBackend(provider.Options{
		Name:          bc.Name,
		BaseURL:       bc.BaseURL,
		APIVersion:    bc.APIVersion,
		Protocol:      bc.Protocol,
		APIKey:        bc.APIKey,
		ModelPrefix:   bc.ModelPrefix,
		ModelMap:      bc.ModelMap,
		Headers:       bc.Headers,
		Timeout:       bc.Timeout,
		Capacity:      bc.Capacity,
		HealthPath:    effectiveHealthPath(bc),
		HealthTimeout: bc.HealthTimeout,
	})
}

func compileRoutes(cfg *config.Config, backends map[string]*backendRuntime) []*routeRuntime {
	routes := make([]*routeRuntime, 0, len(cfg.Routes))
	for i := range cfg.Routes {
		rc := cfg.Routes[i]
		rr := &routeRuntime{cfg: rc}
		for _, bn := range rc.Backends {
			if br, ok := backends[bn]; ok {
				rr.backends = append(rr.backends, br)
			}
		}
		routes = append(routes, rr)
	}
	return routes
}

// New compiles a config into a Router.
func New(cfg *config.Config, m *metrics.Registry) (*Router, error) {
	r := &Router{
		cfg:      cfg,
		metrics:  m,
		backends: make(map[string]*backendRuntime, len(cfg.Backends)),
	}
	for i := range cfg.Backends {
		bc := cfg.Backends[i]
		br := &backendRuntime{
			cfg:     bc,
			client:  newProviderClient(bc),
			breaker: newBreakerFromConfig(cfg.Breaker),
		}
		br.healthy.Store(true)
		r.backends[bc.Name] = br
	}
	r.policy = compilePolicy(cfg)
	r.routes = compileRoutes(cfg, r.backends)
	return r, nil
}

// SetLimiter attaches a rate limiter for the router to use.
func (r *Router) SetLimiter(l RouterLimiter) { r.limiter = l }

// Reload atomically swaps the compiled routing view surgically:
//   - unchanged backend configs keep their runtime (connection pool, capacity
//     slots, breaker, health/cooldown state) when breaker tuning is unchanged;
//   - changed backends get a new client but carry healthy/cooldown state by
//     name, and keep their breaker when breaker tuning is unchanged;
//   - breakers are rebuilt with new tuning only when breaker config changed.
//
// Idle connections of replaced/removed clients are closed after the swap.
func (r *Router) Reload(cfg *config.Config) error {
	if cfg == nil {
		return errors.New("nil config")
	}
	r.mu.RLock()
	oldCfg := r.cfg
	oldBackends := make(map[string]*backendRuntime, len(r.backends))
	for name, br := range r.backends {
		oldBackends[name] = br
	}
	r.mu.RUnlock()

	sameBreaker := oldCfg != nil && reflect.DeepEqual(oldCfg.Breaker, cfg.Breaker)
	newBackends := make(map[string]*backendRuntime, len(cfg.Backends))
	reusedClients := make(map[*provider.Backend]bool)
	for i := range cfg.Backends {
		bc := cfg.Backends[i]
		old := oldBackends[bc.Name]
		sameBackend := old != nil && reflect.DeepEqual(old.cfg, bc)
		breakerEnabledMatches := old != nil && (old.breaker != nil) == cfg.Breaker.Enabled

		if sameBackend && sameBreaker && breakerEnabledMatches {
			newBackends[bc.Name] = old
			reusedClients[old.client] = true
			continue
		}

		var client *provider.Backend
		if sameBackend && old.client != nil {
			client = old.client
			reusedClients[client] = true
		} else {
			client = newProviderClient(bc)
		}

		var brk *resilience.Breaker
		if cfg.Breaker.Enabled {
			if old != nil && old.breaker != nil && sameBreaker {
				brk = old.breaker // tuning unchanged: preserve breaker state
			} else {
				brk = newBreakerFromConfig(cfg.Breaker)
			}
		}

		br := &backendRuntime{cfg: bc, client: client, breaker: brk}
		if old != nil {
			br.healthy.Store(old.healthy.Load())
			br.cooldownUntil.Store(old.cooldownUntil.Load())
		} else {
			br.healthy.Store(true)
		}
		newBackends[bc.Name] = br
	}

	var toClose []*provider.Backend
	for _, old := range oldBackends {
		if old.client != nil && !reusedClients[old.client] {
			toClose = append(toClose, old.client)
		}
	}

	newRoutes := compileRoutes(cfg, newBackends)

	r.mu.Lock()
	r.cfg = cfg
	r.backends = newBackends
	r.routes = newRoutes
	r.policy = compilePolicy(cfg)
	r.mu.Unlock()

	for _, c := range toClose {
		c.CloseIdleConnections()
	}
	return nil
}

// compilePolicy derives the retry policy from config.
func compilePolicy(cfg *config.Config) *policy {
	p := &policy{
		retryMax:     cfg.Retry.MaxAttempts,
		backoffBase:  cfg.Retry.BackoffBase,
		maxBackoff:   cfg.Retry.MaxBackoff,
		retryOnTo:    cfg.Retry.RetryOnTimeout,
		cooldown:     cfg.Retry.BackendCooldown,
		maxBodyBytes: cfg.Server.MaxBodyBytes,
	}
	p.extraRetry = make(map[int]bool)
	for _, s := range cfg.Retry.RetryStatuses {
		p.extraRetry[s] = true
	}
	return p
}

// Route returns the route info matching a model, or the catch-all.
func (r *Router) Route(model string) *RouteInfo {
	rr := r.routeRuntime(model)
	return rr.Info()
}

// routeFrom finds the matching route in an immutable route slice.
func routeFrom(routes []*routeRuntime, model string) *routeRuntime {
	if len(routes) == 0 {
		return nil
	}
	for _, rt := range routes {
		if len(rt.cfg.Models) == 0 {
			continue // catch-all checked last
		}
		for _, m := range rt.cfg.Models {
			if m == model {
				return rt
			}
		}
	}
	for _, rt := range routes {
		if len(rt.cfg.Models) == 0 {
			return rt
		}
	}
	return nil
}

// routeRuntime returns the route runtime matching a model, or the catch-all.
func (r *Router) routeRuntime(model string) *routeRuntime {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return routeFrom(r.routes, model)
}

// snapshotFor freezes the route and policy for one request under a single
// lock, so an in-flight request is unaffected by a concurrent Reload.
func (r *Router) snapshotFor(model string) (*routeRuntime, *policy) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return routeFrom(r.routes, model), r.policy
}

// resolveBackends returns an ordered candidate list for a request on rt,
// applying the route's strategy. Open breakers are moved to the tail.
func (r *Router) resolveBackends(rt *routeRuntime) []*backendRuntime {
	cands := make([]*backendRuntime, 0, len(rt.backends))
	for _, br := range rt.backends {
		if br.cfg.Disabled {
			continue
		}
		cands = append(cands, br)
	}
	switch rt.cfg.Strategy {
	case config.StrategyPriority:
		sort.SliceStable(cands, func(i, j int) bool {
			return cands[i].cfg.Priority < cands[j].cfg.Priority
		})
	case config.StrategyWeighted:
		weightedShuffle(cands)
	case config.StrategyLatency:
		sort.SliceStable(cands, func(i, j int) bool {
			return latencyOf(cands[i]) < latencyOf(cands[j])
		})
	}
	// Stable partition: move open-breaker backends to the tail so healthy
	// candidates are tried first. Two-pointer scan avoids unbounded swaps.
	lo, hi := 0, len(cands)-1
	for lo < hi {
		// Advance lo while cands[lo] is eligible.
		for lo < hi && !isOpen(cands[lo]) {
			lo++
		}
		// Advance hi while cands[hi] is ineligible.
		for lo < hi && isOpen(cands[hi]) {
			hi--
		}
		if lo < hi {
			cands[lo], cands[hi] = cands[hi], cands[lo]
			lo++
			hi--
		}
	}
	return cands
}

func isOpen(br *backendRuntime) bool {
	return br.breaker != nil && br.breaker.State() == resilience.StateOpen
}

func latencyOf(br *backendRuntime) time.Duration {
	if br.breaker == nil {
		return 0
	}
	return br.breaker.Latency()
}

// weightedShuffle permutes brs so heavier backends tend to lead the
// candidate list, spreading load proportionally. Each position selects an
// element with probability proportional to its own weight, so weights must
// travel with the elements as they are swapped.
func weightedShuffle(brs []*backendRuntime) {
	weights := make([]int, len(brs))
	for i, br := range brs {
		w := br.cfg.Weight
		if w <= 0 {
			w = 1
		}
		weights[i] = w
	}
	for i := 0; i < len(brs)-1; i++ {
		rem := 0
		for j := i; j < len(brs); j++ {
			rem += weights[j]
		}
		if rem <= 0 {
			break
		}
		r := rand.Intn(rem)
		idx := i
		acc := 0
		for j := i; j < len(brs); j++ {
			acc += weights[j]
			if r < acc {
				idx = j
				break
			}
		}
		brs[i], brs[idx] = brs[idx], brs[i]
		weights[i], weights[idx] = weights[idx], weights[i]
	}
}

// retryableStatus reports whether an upstream response status should be retried.
func retryableStatus(code int, p *policy) bool {
	switch {
	case code == http.StatusTooManyRequests:
		return true
	case code >= 500 && code <= 599:
		return true
	case code == http.StatusRequestTimeout || code == http.StatusGatewayTimeout:
		return true
	default:
		return p.extraRetry[code]
	}
}

// backendAttributableStatus reports whether an upstream status indicates a
// backend fault that should feed the circuit breaker and park the backend.
// Client errors (400/404/422/...) and redirects are not backend faults.
func backendAttributableStatus(code int, p *policy) bool {
	switch {
	case code == http.StatusRequestTimeout || code == http.StatusTooManyRequests:
		return true
	case code == http.StatusGatewayTimeout:
		return true
	case code >= 500 && code <= 599:
		return true
	default:
		return p.extraRetry[code]
	}
}

// retryableErr reports whether a transport error should be retried on
// another backend. Timeouts are only retried when retry_on_timeout is set;
// other transport errors are always retryable.
func retryableErr(err error, p *policy) bool {
	if !p.retryOnTo {
		if errors.Is(err, context.DeadlineExceeded) {
			return false
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			return false
		}
	}
	return true
}

// Execute routes a non-streaming request. model is the requested model,
// endpoint is e.g. "chat/completions". header carries caller headers for
// auth passthrough. Attempts are made across eligible backends until one
// returns a non-retryable status or the attempt budget is exhausted.
func (r *Router) Execute(ctx context.Context, model, endpoint string, body []byte, header http.Header) (*Outcome, error) {
	rt, p := r.snapshotFor(model)
	if rt == nil {
		return nil, errors.New("no route for model " + model)
	}
	cands := r.resolveBackends(rt)
	if len(cands) == 0 {
		return nil, errors.New("no eligible backends for route " + rt.cfg.Name)
	}

	rewritten, err := applyRouteRewrite(rt.cfg, body)
	if err != nil {
		return nil, err
	}
	body = rewritten

	var lastErr error
	var lastOut *provider.Result // last non-nil result for error propagation
	var lastBackend string
	for attempt := 0; attempt < p.retryMax; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		br := r.pickBackend(cands)
		if br == nil {
			lastErr = errors.New("all backends unavailable (circuit open or in cooldown)")
			break
		}
		out, retry, err := r.tryOne(ctx, br, endpoint, body, header, p)
		if err == nil && !retry {
			return &Outcome{
				Backend:    br.cfg.Name,
				Protocol:   br.cfg.Protocol,
				Result:     out,
				Attempts:   attempt + 1,
				StatusCode: out.StatusCode,
			}, nil
		}
		if ctx.Err() != nil {
			// Caller cancellation / deadline: not a backend fault, do not
			// feed the breaker, park, or retry.
			return nil, ctx.Err()
		}
		br.park(p.cooldown)
		if out != nil {
			lastOut = out
			lastBackend = br.cfg.Name
		}
		if err != nil {
			lastErr = err
			if !retry {
				break // non-retryable error (e.g. timeout with retry_on_timeout off)
			}
		} else {
			lastErr = fmt.Errorf("upstream %s returned status %d", br.cfg.Name, out.StatusCode)
		}
		if attempt < p.retryMax-1 {
			wait := r.attemptWait(attempt, out, p)
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if r.metrics != nil {
				r.metrics.Counter("router_retries_total", 1)
			}
			r.rotate(cands, br)
		}
	}
	if lastErr == nil {
		lastErr = errors.New("request failed after all attempts")
	}
	status := http.StatusBadGateway
	if lastOut != nil {
		status = lastOut.StatusCode
	}
	return &Outcome{
		Attempts:   p.retryMax,
		Backend:    lastBackend,
		Result:     lastOut,
		FinalError: lastErr,
		StatusCode: status,
	}, lastErr
}

// attemptWait computes the wait before the next attempt: Retry-After for
// status retries, exponential backoff + jitter for transport errors.
func (r *Router) attemptWait(attempt int, out *provider.Result, p *policy) time.Duration {
	if out != nil {
		if wait := retryAfter(out.Header); wait > 0 {
			// Cap Retry-After to avoid unbounded stalls.
			if wait > p.maxBackoff {
				wait = p.maxBackoff
			}
			return wait
		}
	}
	backoff := p.backoffBase * time.Duration(1<<uint(attempt))
	if backoff > p.maxBackoff {
		backoff = p.maxBackoff
	}
	return backoff + time.Duration(rand.Int63n(int64(backoff/5+1)))
}

// pickBackend returns the first candidate whose breaker allows and whose
// health/cooldown gates are open.
func (r *Router) pickBackend(cands []*backendRuntime) *backendRuntime {
	for _, br := range cands {
		if !br.healthy.Load() || br.cooledDown() {
			continue
		}
		if br.breaker != nil {
			if br.breaker.Allow() == nil {
				return br
			}
			continue
		}
		return br
	}
	return nil
}

// tryOne performs a single backend attempt and reports whether the status
// should be retried elsewhere. The breaker is updated on outcome.
func (r *Router) tryOne(ctx context.Context, br *backendRuntime, endpoint string, body []byte, header http.Header, p *policy) (*provider.Result, bool, error) {
	start := time.Now()
	res, err := br.client.Do(ctx, endpoint, body, header, p.maxBodyBytes)
	lat := time.Since(start)
	if err != nil {
		if ctx.Err() != nil {
			// Caller went away: ignore for breaker and cooldown state.
			return nil, false, err
		}
		if br.breaker != nil {
			br.breaker.Failure()
		}
		if r.metrics != nil {
			r.metrics.Counter("router_backend_errors_total", 1)
		}
		return nil, retryableErr(err, p), err
	}
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		if br.breaker != nil {
			br.breaker.Success(lat)
		}
		return res, false, nil
	}
	if res.StatusCode >= 300 && res.StatusCode < 400 {
		// Redirects are a valid non-retryable upstream answer, not a backend
		// failure; pass them through to the caller.
		return res, false, nil
	}
	if backendAttributableStatus(res.StatusCode, p) {
		if br.breaker != nil {
			br.breaker.Failure()
		}
	}
	return res, retryableStatus(res.StatusCode, p), nil
}

func (r *Router) rotate(cands []*backendRuntime, br *backendRuntime) {
	if len(cands) < 2 {
		return
	}
	for i, c := range cands {
		if c == br {
			copy(cands[i:], cands[i+1:])
			cands[len(cands)-1] = br
			return
		}
	}
}

// Stream routes a streaming request. The returned stream must be drained and
// closed by the caller.
func (r *Router) Stream(ctx context.Context, model, endpoint string, body []byte, header http.Header) (*StreamOutcome, error) {
	rt, p := r.snapshotFor(model)
	if rt == nil {
		return nil, errors.New("no route for model " + model)
	}
	cands := r.resolveBackends(rt)
	if len(cands) == 0 {
		return nil, errors.New("no eligible backends for route " + rt.cfg.Name)
	}

	rewritten, err := applyRouteRewrite(rt.cfg, body)
	if err != nil {
		return nil, err
	}
	body = rewritten

	for attempt := 0; attempt < p.retryMax; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		br := r.pickBackend(cands)
		if br == nil {
			return &StreamOutcome{Attempts: attempt, Status: http.StatusServiceUnavailable, Error: errors.New("all backends unavailable")}, errors.New("all backends unavailable")
		}
		stream, err := br.client.Stream(ctx, endpoint, body, header)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if br.breaker != nil {
				br.breaker.Failure()
			}
			if r.metrics != nil {
				r.metrics.Counter("router_backend_errors_total", 1)
			}
			br.park(p.cooldown)
			if retryableErr(err, p) && attempt < p.retryMax-1 {
				wait := r.attemptWait(attempt, nil, p)
				select {
				case <-time.After(wait):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				if r.metrics != nil {
					r.metrics.Counter("router_retries_total", 1)
				}
				r.rotate(cands, br)
				continue
			}
			return &StreamOutcome{Attempts: attempt + 1, Error: err}, err
		}
		if stream.StatusCode >= 200 && stream.StatusCode < 300 {
			if br.breaker != nil {
				br.breaker.Success(stream.Latency)
			}
			return &StreamOutcome{Backend: br.cfg.Name, Protocol: br.cfg.Protocol, Stream: stream, Attempts: attempt + 1, Status: stream.StatusCode}, nil
		}
		// Non-2xx/3xx stream open (e.g. 429/503 before body). Surface the
		// error body, then retry if the status is retryable.
		eb, _ := readSmall(stream.Body)
		stream.Body.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		attributable := backendAttributableStatus(stream.StatusCode, p)
		if attributable && br.breaker != nil {
			br.breaker.Failure()
		}
		if attributable {
			br.park(p.cooldown)
		}
		if retryableStatus(stream.StatusCode, p) && attempt < p.retryMax-1 {
			wait := r.attemptWait(attempt, &provider.Result{Header: stream.Header}, p)
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if r.metrics != nil {
				r.metrics.Counter("router_retries_total", 1)
			}
			r.rotate(cands, br)
			continue
		}
		return &StreamOutcome{
			Backend:  br.cfg.Name,
			Protocol: br.cfg.Protocol,
			Attempts: attempt + 1,
			Status:   stream.StatusCode,
			Error:    fmt.Errorf("upstream %s: status %d: %s", br.cfg.Name, stream.StatusCode, truncate(eb, 512)),
		}, nil
	}
	return &StreamOutcome{Status: http.StatusBadGateway, Error: errors.New("stream failed after all attempts")}, errors.New("stream failed after all attempts")
}

func readSmall(r io.Reader) ([]byte, error) {
	return io.ReadAll(io.LimitReader(r, 4096))
}

// applyRouteRewrite applies a route-level model_rewrite map to the request
// body before forwarding. Bodies that are not JSON, or with no model field,
// pass through unchanged. Backend-level maps/prefixes apply afterwards.
func applyRouteRewrite(rc config.Route, body []byte) ([]byte, error) {
	if rc.ModelRewrite == nil || len(rc.ModelRewrite.Map) == 0 {
		return body, nil
	}
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		return body, nil
	}
	m, ok := obj["model"].(string)
	if !ok {
		return body, nil
	}
	for _, mm := range rc.ModelRewrite.Map {
		if mm.From == m {
			obj["model"] = mm.To
			break
		}
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// effectiveHealthPath returns the health path to probe, or "" when checks are
// explicitly disabled (health_check: off).
func effectiveHealthPath(bc config.Backend) string {
	if strings.EqualFold(strings.TrimSpace(bc.HealthCheck), "off") {
		return ""
	}
	return bc.HealthPath
}

// CheckHealth probes every enabled backend concurrently, each bounded by its
// own health_timeout (applied in the provider), and updates healthy flags.
// Backends with checking disabled stay healthy. It never blocks longer than
// ctx allows.
func (r *Router) CheckHealth(ctx context.Context) {
	r.mu.RLock()
	backends := make([]*backendRuntime, 0, len(r.backends))
	for _, br := range r.backends {
		backends = append(backends, br)
	}
	r.mu.RUnlock()

	var wg sync.WaitGroup
	for _, br := range backends {
		if effectiveHealthPath(br.cfg) == "" {
			br.healthy.Store(true)
			continue
		}
		wg.Add(1)
		go func(br *backendRuntime) {
			defer wg.Done()
			if err := br.client.HealthCheck(ctx); err != nil {
				br.healthy.Store(false)
			} else {
				br.healthy.Store(true)
			}
		}(br)
	}
	wg.Wait()
}

// AnyHealthyBackend reports whether at least one enabled backend is currently
// marked healthy. Used by /readyz when require_healthy_backend is enabled.
func (r *Router) AnyHealthyBackend() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, br := range r.backends {
		if br.cfg.Disabled {
			continue
		}
		if br.healthy.Load() {
			return true
		}
	}
	return false
}

func truncate(b []byte, n int) string {
	s := string(b)
	if len(s) > n {
		s = s[:n]
	}
	return strings.TrimSpace(s)
}

func retryAfter(h http.Header) time.Duration {
	ra := h.Get("Retry-After")
	if ra == "" {
		return 0
	}
	if secs, err := time.ParseDuration(ra); err == nil {
		return secs
	}
	if secs, err := time.ParseDuration(ra + "s"); err == nil {
		return secs
	}
	if t, err := http.ParseTime(ra); err == nil {
		d := time.Until(t)
		if d > 0 {
			return d
		}
	}
	return 0
}

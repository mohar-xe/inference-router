package router

import (
	"inference_router/internal/config"
	"inference_router/internal/resilience"
)

// RouteInfo is a read-only view of a route for consumers outside the
// package (e.g. the HTTP layer) that need the route's config or backend set.
type RouteInfo struct {
	rr *routeRuntime
}

// Info returns a read-only view of the route, or nil if unknown.
func (rr *routeRuntime) Info() *RouteInfo {
	if rr == nil {
		return nil
	}
	return &RouteInfo{rr: rr}
}

// Cfg returns the route's configuration.
func (info *RouteInfo) Cfg() config.Route {
	if info == nil {
		return config.Route{}
	}
	return info.rr.cfg
}

// Model returns the route name for bookkeeping.
func (info *RouteInfo) Name() string {
	if info == nil {
		return ""
	}
	return info.rr.cfg.Name
}

// Backends returns the configured backend names for the route.
func (info *RouteInfo) Backends() []string {
	if info == nil {
		return nil
	}
	out := make([]string, 0, len(info.rr.backends))
	for _, br := range info.rr.backends {
		out = append(out, br.cfg.Name)
	}
	return out
}

// BackendRuntimeInfo is a read-only view of a backend for observability.
type BackendRuntimeInfo struct {
	br *backendRuntime
}

// Name returns the backend name.
func (b *BackendRuntimeInfo) Name() string { return b.br.cfg.Name }

// Breaker returns the backend's circuit breaker, or nil if disabled.
func (b *BackendRuntimeInfo) Breaker() *resilience.Breaker { return b.br.breaker }

// Backends returns a snapshot of all compiled backends.
func (r *Router) Backends() []*BackendRuntimeInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*BackendRuntimeInfo, 0, len(r.backends))
	for _, br := range r.backends {
		out = append(out, &BackendRuntimeInfo{br: br})
	}
	return out
}

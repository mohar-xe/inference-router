// Package metrics is a dependency-free Prometheus-compatible metrics registry
// for the router. It exposes counters, histograms, and gauges via a simple
// text exposition format on the /metrics endpoint.
package metrics

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// Registry holds all metrics. Safe for concurrent use.
type Registry struct {
	mu       sync.RWMutex
	counters map[string]uint64
	gauges   map[string]float64
	histos   map[string]*histogram
	help     map[string]string
}

type histogram struct {
	buckets []float64
	counts  []uint64
	sum     float64
}

// NewRegistry creates an empty registry.
func NewRegistry() *Registry {
	return &Registry{
		counters: make(map[string]uint64),
		gauges:   make(map[string]float64),
		histos:   make(map[string]*histogram),
		help:     make(map[string]string),
	}
}

// Counter increments a counter metric, creating it if needed.
func (r *Registry) Counter(name string, delta uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counters[name] += delta
}

// SetGauge sets an absolute gauge value.
func (r *Registry) SetGauge(name string, v float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gauges[name] = v
}

// AddGauge adjusts a gauge value.
func (r *Registry) AddGauge(name string, delta float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gauges[name] += delta
}

// Histogram records a sample into a histogram with the given bucket edges.
// Buckets must be provided on first use; later calls with different buckets
// are ignored.
func (r *Registry) Histogram(name string, buckets []float64, v float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	h, ok := r.histos[name]
	if !ok {
		h = &histogram{buckets: append([]float64(nil), buckets...), counts: make([]uint64, len(buckets)+1)}
		r.histos[name] = h
	}
	h.sum += v
	for i, b := range h.buckets {
		if v <= b {
			h.counts[i]++
		}
	}
	h.counts[len(h.buckets)]++
}

// HistogramObserve is an alias for timing helpers.
func (r *Registry) HistogramObserve(name string, buckets []float64, v time.Duration) {
	r.Histogram(name, buckets, v.Seconds())
}

// SetHelp registers a help string for a metric (for exposition).
func (r *Registry) SetHelp(name, help string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.help[name] = help
}

// splitName separates a metric name from its `{label="value",...}` suffix.
// The registry stores labeled metrics under their full name; exposition
// splits them so HELP/TYPE lines carry the base name and samples carry the
// labels.
func splitName(name string) (base, labels string) {
	if i := strings.IndexByte(name, '{'); i >= 0 {
		return name[:i], name[i:]
	}
	return name, ""
}

// Render produces the Prometheus text exposition format.
func (r *Registry) Render() string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var b strings.Builder
	emit := func(name, help, typ string, value float64) {
		base, labels := splitName(name)
		if help == "" {
			help = base
		}
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n%s%s %s\n", base, help, base, typ, base, labels, formatFloat(value))
	}

	cnames := make([]string, 0, len(r.counters))
	for n := range r.counters {
		cnames = append(cnames, n)
	}
	sort.Strings(cnames)
	for _, n := range cnames {
		emit(n, r.help[n], "counter", float64(r.counters[n]))
	}

	gnames := make([]string, 0, len(r.gauges))
	for n := range r.gauges {
		gnames = append(gnames, n)
	}
	sort.Strings(gnames)
	for _, n := range gnames {
		emit(n, r.help[n], "gauge", r.gauges[n])
	}

	hnames := make([]string, 0, len(r.histos))
	for n := range r.histos {
		hnames = append(hnames, n)
	}
	sort.Strings(hnames)
	for _, n := range hnames {
		h := r.histos[n]
		base, _ := splitName(n)
		help := r.help[n]
		if help == "" {
			help = base
		}
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s histogram\n", base, help, base)
		for i, upper := range h.buckets {
			fmt.Fprintf(&b, "%s_bucket{le=\"%s\"} %d\n", base, formatFloat(upper), h.counts[i])
		}
		fmt.Fprintf(&b, "%s_bucket{le=\"+Inf\"} %d\n", base, h.counts[len(h.counts)-1])
		fmt.Fprintf(&b, "%s_sum %s\n", base, formatFloat(h.sum))
		fmt.Fprintf(&b, "%s_count %d\n", base, h.counts[len(h.counts)-1])
	}
	return b.String()
}

func formatFloat(v float64) string {
	if v == float64(int64(v)) {
		return fmt.Sprintf("%d", int64(v))
	}
	return fmt.Sprintf("%g", v)
}

// DefaultLatencyBuckets returns a sensible set of latency buckets in seconds.
func DefaultLatencyBuckets() []float64 {
	return []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}
}

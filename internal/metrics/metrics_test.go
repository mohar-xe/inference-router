package metrics

import (
	"strings"
	"testing"
)

func TestCounterAndHelp(t *testing.T) {
	r := NewRegistry()
	r.SetHelp("router_requests_total", "Total inference requests handled")
	r.Counter("router_requests_total", 3)
	r.Counter("router_requests_total", 2)

	out := r.Render()
	if !strings.Contains(out, "# HELP router_requests_total Total inference requests handled") {
		t.Fatalf("missing HELP line: %s", out)
	}
	if !strings.Contains(out, "# TYPE router_requests_total counter") {
		t.Fatalf("missing TYPE line: %s", out)
	}
	if !strings.Contains(out, "router_requests_total 5") {
		t.Fatalf("missing sample: %s", out)
	}
}

func TestLabeledMetricExposition(t *testing.T) {
	r := NewRegistry()
	r.SetHelp("router_breaker_state", "Circuit breaker state per backend")
	r.SetGauge("router_breaker_state{backend=\"openai\"}", 0)
	r.SetGauge("router_breaker_state{backend=\"anthropic\"}", 1)

	out := r.Render()
	// HELP/TYPE must carry the base name only.
	if !strings.Contains(out, "# TYPE router_breaker_state gauge") {
		t.Fatalf("missing TYPE for base name: %s", out)
	}
	if !strings.Contains(out, `router_breaker_state{backend="openai"} 0`) {
		t.Fatalf("missing labeled sample: %s", out)
	}
	if !strings.Contains(out, `router_breaker_state{backend="anthropic"} 1`) {
		t.Fatalf("missing labeled sample: %s", out)
	}
	if strings.Contains(out, "router_breaker_state{backend=\"openai\"} gauge") {
		t.Fatalf("TYPE line must not carry labels: %s", out)
	}
}

func TestHistogram(t *testing.T) {
	r := NewRegistry()
	buckets := []float64{0.1, 1}
	r.Histogram("router_latency_seconds", buckets, 0.05)
	r.Histogram("router_latency_seconds", buckets, 0.5)

	out := r.Render()
	if !strings.Contains(out, "# TYPE router_latency_seconds histogram") {
		t.Fatalf("missing histogram TYPE: %s", out)
	}
	if !strings.Contains(out, `router_latency_seconds_bucket{le="0.1"} 1`) {
		t.Fatalf("wrong bucket counts: %s", out)
	}
	if !strings.Contains(out, `router_latency_seconds_bucket{le="1"} 2`) {
		t.Fatalf("wrong bucket counts: %s", out)
	}
	if !strings.Contains(out, `router_latency_seconds_bucket{le="+Inf"} 2`) {
		t.Fatalf("wrong +Inf count: %s", out)
	}
	if !strings.Contains(out, "router_latency_seconds_sum 0.55") || !strings.Contains(out, "router_latency_seconds_count 2") {
		t.Fatalf("wrong sum/count: %s", out)
	}
}

func TestSortedOutput(t *testing.T) {
	r := NewRegistry()
	r.Counter("router_b", 1)
	r.Counter("router_a", 1)
	out := r.Render()
	if strings.Index(out, "router_a") > strings.Index(out, "router_b") {
		t.Fatalf("output not sorted: %s", out)
	}
}

func BenchmarkMetricsCounter(b *testing.B) {
	r := NewRegistry()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		r.Counter("router_requests_total", 1)
	}
}

func BenchmarkMetricsHistogram(b *testing.B) {
	r := NewRegistry()
	buckets := DefaultLatencyBuckets()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		r.Histogram("router_latency_seconds", buckets, 0.123)
	}
}

func BenchmarkMetricsRender(b *testing.B) {
	r := NewRegistry()
	for i := 0; i < 50; i++ {
		r.Counter("router_metric_"+string(rune('a'+i%26)), 1)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Render()
	}
}

package resilience

import (
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock is a manually-advanceable clock for deterministic breaker tests.
type fakeClock struct {
	now atomic.Int64 // unixnano
}

func (f *fakeClock) Now() time.Time          { return time.Unix(0, f.now.Load()) }
func (f *fakeClock) Advance(d time.Duration) { f.now.Add(int64(d)) }

func TestEWMAConverges(t *testing.T) {
	clk := &fakeClock{}
	e := NewEWMA(2 * time.Second)
	e.setClock(clk.Now)
	for i := 0; i < 100; i++ {
		e.Add(100 * time.Millisecond)
		clk.Advance(5 * time.Millisecond)
	}
	v := e.Value()
	if v <= 0.05 || v > 0.2 {
		t.Fatalf("expected EWMA near 100ms, got %v", v)
	}
}

func TestEWMADecaysIdle(t *testing.T) {
	clk := &fakeClock{}
	e := NewEWMA(200 * time.Millisecond)
	e.setClock(clk.Now)
	e.Add(500 * time.Millisecond)
	clk.Advance(5 * time.Millisecond)
	// Idle for a few half-lives.
	clk.Advance(2 * time.Second)
	v := e.Value()
	if v >= 0.05 {
		t.Fatalf("idle gap should decay estimate; got %v", v)
	}
}

func TestBreakerTripsAndRecovers(t *testing.T) {
	clk := &fakeClock{}
	brk := NewBreaker(Config{
		Window:           time.Second,
		FailureThreshold: 3,
		FailureRate:      0.5,
		MinSamples:       5,
		Cooldown:         time.Second,
		HalfOpenMax:      1,
		SuccessThreshold: 2,
	})
	brk.now = clk.Now

	// 3 failures then 2 successes keeps the rate < 0.5? No:
	// 3 fails / 5 samples = 0.6 >= 0.5 and fails >= 3, but the trip is only
	// evaluated on failure records (a success cannot newly satisfy the trip
	// conditions), so the window must see one more failure to open.
	for i := 0; i < 3; i++ {
		if err := brk.Allow(); err != nil {
			t.Fatalf("unexpected rejection: %v", err)
		}
		brk.Failure()
		clk.Advance(5 * time.Millisecond)
	}
	if brk.State() != StateClosed {
		t.Fatalf("expected breaker still closed with 3 fails / <5 samples, got %v", brk.State())
	}
	// Two successes to reach MinSamples with rate 0.6.
	for i := 0; i < 2; i++ {
		if err := brk.Allow(); err != nil {
			t.Fatalf("unexpected rejection: %v", err)
		}
		brk.Success(10 * time.Millisecond)
		clk.Advance(5 * time.Millisecond)
	}
	if brk.State() != StateClosed {
		t.Fatalf("expected breaker still closed after successes (trips evaluate on failures), got %v", brk.State())
	}
	// The next failure trips: 4 fails / 6 samples = 0.667 >= 0.5.
	if err := brk.Allow(); err != nil {
		t.Fatalf("unexpected rejection: %v", err)
	}
	brk.Failure()
	if brk.State() != StateOpen {
		t.Fatalf("expected breaker open, got %v", brk.State())
	}
	if brk.Trips() != 1 {
		t.Fatalf("expected 1 trip, got %d", brk.Trips())
	}

	// While open, requests are rejected.
	if err := brk.Allow(); err != ErrOpen {
		t.Fatalf("expected ErrOpen, got %v", err)
	}

	// After cooldown, a probe is allowed.
	clk.Advance(1100 * time.Millisecond)
	if err := brk.Allow(); err != nil {
		t.Fatalf("expected half-open probe allowed, got %v", err)
	}
	if brk.State() != StateHalfOpen {
		t.Fatalf("expected half-open, got %v", brk.State())
	}

	// A probe failure reopens.
	brk.Failure()
	if brk.State() != StateOpen {
		t.Fatalf("expected reopened, got %v", brk.State())
	}

	// Through cooldown again, two successful probes close.
	clk.Advance(1100 * time.Millisecond)
	if err := brk.Allow(); err != nil {
		t.Fatalf("probe 1 failed: %v", err)
	}
	brk.Success(5 * time.Millisecond)
	if brk.State() != StateHalfOpen {
		t.Fatalf("expected still half-open after 1 success, got %v", brk.State())
	}
	clk.Advance(10 * time.Millisecond)
	if err := brk.Allow(); err != nil {
		t.Fatalf("probe 2 failed: %v", err)
	}
	brk.Success(5 * time.Millisecond)
	if brk.State() != StateClosed {
		t.Fatalf("expected closed after success threshold, got %v", brk.State())
	}
}

// TestBreakerLatencyUpdates verifies NewBreaker initialises the EWMA so later
// low-latency samples pull the estimate down instead of freezing at the first
// sample.
func TestBreakerLatencyUpdates(t *testing.T) {
	clk := &fakeClock{}
	brk := NewBreaker(Config{Window: time.Second})
	brk.now = clk.Now
	brk.latency.setClock(clk.Now)

	brk.Success(time.Second)
	if got := brk.Latency(); got != time.Second {
		t.Fatalf("first sample latency = %v, want 1s", got)
	}
	for i := 0; i < 5; i++ {
		clk.Advance(2 * time.Second)
		brk.Success(10 * time.Millisecond)
	}
	if got := brk.Latency(); got >= 500*time.Millisecond {
		t.Fatalf("EWMA did not adapt downward after low samples: %v", got)
	}
}

func TestBreakerSlowRejects(t *testing.T) {
	clk := &fakeClock{}
	brk := NewBreaker(Config{
		Window:      time.Second,
		SlowLatency: 100 * time.Millisecond,
	})
	brk.now = clk.Now
	brk.latency.setClock(clk.Now)
	// Inflate the EWMA beyond the threshold.
	for i := 0; i < 10; i++ {
		brk.Success(500 * time.Millisecond)
		clk.Advance(5 * time.Millisecond)
	}
	if err := brk.Allow(); err != ErrSlow {
		t.Fatalf("expected ErrSlow, got %v", err)
	}
}

func BenchmarkBreakerAllowClosed(b *testing.B) {
	brk := NewBreaker(Config{Window: 30 * time.Second})
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = brk.Allow()
	}
}

func BenchmarkBreakerRecordSuccess(b *testing.B) {
	brk := NewBreaker(Config{Window: 30 * time.Second})
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		brk.Success(10 * time.Millisecond)
	}
}

func BenchmarkEWMAAdd(b *testing.B) {
	e := NewEWMA(time.Second)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		e.Add(10 * time.Millisecond)
	}
}

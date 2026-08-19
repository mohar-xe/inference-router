package ratelimit

import (
	"sync"
	"testing"
	"time"
)

// fakeClock is a manually-advanceable clock (same package, so we can set
// l.now directly).
type fakeClock struct {
	t time.Time
}

func (f *fakeClock) Now() time.Time          { return f.t }
func (f *fakeClock) Advance(d time.Duration) { f.t = f.t.Add(d) }

func newTestLimiter(rules []Rule) (*Limiter, *fakeClock) {
	clk := &fakeClock{t: time.Unix(0, 0)}
	l := New(rules, 100)
	l.now = clk.Now
	return l, clk
}

func TestBucketRefills(t *testing.T) {
	l, clk := newTestLimiter([]Rule{{Name: "r", RPS: 10, Burst: 10}})
	for i := 0; i < 10; i++ {
		r := l.Allow("r", "k")
		if !r.Allowed {
			t.Fatalf("expected allow at #%d", i)
		}
	}
	// 11th within burst window should be denied.
	if r := l.Allow("r", "k"); r.Allowed {
		t.Fatal("expected denial after burst exhausted")
	}
	// Advance 100ms => RPS 10 = 1 token refilled.
	clk.Advance(100 * time.Millisecond)
	if r := l.Allow("r", "k"); !r.Allowed {
		t.Fatalf("expected allow after refill")
	}
}

func TestSeparateKeys(t *testing.T) {
	l, _ := newTestLimiter([]Rule{{Name: "r", RPS: 2, Burst: 2}})
	// Two different keys each get their own burst of 2.
	if !l.Allow("r", "a").Allowed {
		t.Fatal("a1")
	}
	if !l.Allow("r", "b").Allowed {
		t.Fatal("b1")
	}
	if !l.Allow("r", "a").Allowed {
		t.Fatal("a still has a token")
	}
	if !l.Allow("r", "b").Allowed {
		t.Fatal("b still has a token")
	}
	// Both bursts exhausted now.
	if l.Allow("r", "a").Allowed {
		t.Fatal("a burst exhausted")
	}
	if l.Allow("r", "b").Allowed {
		t.Fatal("b burst exhausted")
	}
}

func TestUnknownRuleAllows(t *testing.T) {
	l, _ := newTestLimiter(nil)
	if !l.Allow("nonexistent", "k").Allowed {
		t.Fatal("unknown rule should allow")
	}
}

func TestConcurrentAllows(t *testing.T) {
	l, _ := newTestLimiter([]Rule{{Name: "r", RPS: 1000, Burst: 1000}})
	var wg sync.WaitGroup
	allowed := make(chan bool, 500)
	for i := 0; i < 500; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			allowed <- l.Allow("r", "k").Allowed
		}()
	}
	wg.Wait()
	close(allowed)
	total := 0
	for a := range allowed {
		if a {
			total++
		}
	}
	if total > 1000 {
		t.Fatalf("over-issued %d tokens", total)
	}
	if total != 500 {
		t.Fatalf("expected all 500 allowed within burst, got %d", total)
	}
}

func TestJanitorEvictsIdle(t *testing.T) {
	l, clk := newTestLimiter([]Rule{{Name: "r", RPS: 1, Burst: 1}})
	l.Allow("r", "k")
	if l.Len() != 1 {
		t.Fatalf("expected 1 bucket, got %d", l.Len())
	}
	stop := l.Janitor(1 * time.Second)
	defer stop()
	// Advance 2s past idle TTL; janitor runs each minute, so drive its ticker
	// by racing: the janitor uses a real 1-minute ticker. To keep the test
	// fast, we directly invoke the eviction logic instead of waiting.
	clk.Advance(2 * time.Second)
	l.janitorOnce(1 * time.Second)
	if l.Len() != 0 {
		t.Fatalf("expected idle bucket evicted, got %d", l.Len())
	}
}

func (l *Limiter) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.buckets)
}

// janitorOnce runs a single janitor sweep (used by tests).
func (l *Limiter) janitorOnce(idleTTL time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cutoff := l.now().Add(-idleTTL)
	for k, b := range l.buckets {
		if b.last.Before(cutoff) {
			delete(l.buckets, k)
		}
	}
}

func TestRetryAfter(t *testing.T) {
	l, _ := newTestLimiter([]Rule{{Name: "r", RPS: 10, Burst: 10}})
	for i := 0; i < 10; i++ {
		l.Allow("r", "k")
	}
	r := l.Allow("r", "k")
	if r.Allowed {
		t.Fatal("expected deny")
	}
	if r.RetryAfter <= 0 {
		t.Fatalf("expected RetryAfter > 0, got %v", r.RetryAfter)
	}
}

func BenchmarkLimiterAllowSameKey(b *testing.B) {
	l := New([]Rule{{Name: "global", RPS: 1000, Burst: 1 << 20}}, 100_000)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		l.Allow("global", "ip:1.2.3.4")
	}
}

func BenchmarkLimiterAllowUniqueKey(b *testing.B) {
	l := New([]Rule{{Name: "global", RPS: 1000, Burst: 1 << 20}}, 100_000)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		l.Allow("global", "ip:"+string(rune('a'+i%26))+string(rune('0'+i%10)))
	}
}

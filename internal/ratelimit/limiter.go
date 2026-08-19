// Package ratelimit implements a token-bucket rate limiter with lazy refill
// and multi-dimension keys. It is safe for concurrent use and self-tidies
// idle buckets via a background janitor.
package ratelimit

import (
	"sync"
	"time"
)

// Result describes a rate-limit decision.
type Result struct {
	Allowed    bool
	Limit      float64       // RPS of the matched rule
	Remaining  float64       // tokens left after the request (if Allowed)
	RetryAfter time.Duration // when a token may be available (if !Allowed)
	Matched    string        // matched key or ""
}

// Rule is a named token-bucket configuration applied to a bucket key.
type Rule struct {
	Name  string
	RPS   float64
	Burst int
}

// Limiter holds a set of rules and lazily-created token buckets keyed by
// rule name + bucket key.
type Limiter struct {
	mu      sync.Mutex
	rules   map[string]Rule
	buckets map[string]*bucket
	maxKeys int
	now     func() time.Time
}

type bucket struct {
	tokens   float64
	last     time.Time
	ruleName string
}

// New creates a Limiter. maxKeys bounds the number of concurrently tracked
// buckets; when exceeded, the least-recently-used bucket is evicted (a
// simple idle-time eviction keeps the map bounded under high tenant churn).
func New(rules []Rule, maxKeys int) *Limiter {
	if maxKeys <= 0 {
		maxKeys = 100_000
	}
	m := make(map[string]Rule, len(rules))
	for _, r := range rules {
		m[r.Name] = r
	}
	return &Limiter{
		rules:   m,
		buckets: make(map[string]*bucket),
		maxKeys: maxKeys,
		now:     time.Now,
	}
}

// Allow returns the rate-limit decision for rule with bucket key.
func (l *Limiter) Allow(rule, key string) Result {
	return l.AllowN(rule, key, 1)
}

// AllowN checks n tokens against rule/key, consuming them only if Allowed.
func (l *Limiter) AllowN(rule, key string, n float64) Result {
	l.mu.Lock()
	defer l.mu.Unlock()

	r, ok := l.rules[rule]
	if !ok {
		// Unknown rule => no limiting.
		return Result{Allowed: true}
	}
	now := l.now()
	k := rule + "\x00" + key
	b, ok := l.buckets[k]
	if !ok {
		if len(l.buckets) >= l.maxKeys {
			l.evictOldest()
		}
		b = &bucket{tokens: float64(r.Burst), last: now, ruleName: rule}
		l.buckets[k] = b
	}
	b.refill(r, now)

	if b.tokens >= n {
		b.tokens -= n
		return Result{
			Allowed:   true,
			Limit:     r.RPS,
			Remaining: b.tokens,
			Matched:   rule,
		}
	}
	// Not enough tokens: estimate when one becomes available.
	wait := time.Duration((n - b.tokens) / r.RPS * float64(time.Second))
	if wait < 0 {
		wait = 0
	}
	return Result{
		Allowed:    false,
		Limit:      r.RPS,
		RetryAfter: wait,
		Matched:    rule,
	}
}

// refill lazily adds tokens accrued since the last refill.
func (b *bucket) refill(r Rule, now time.Time) {
	if now.Before(b.last) {
		return
	}
	elapsed := now.Sub(b.last).Seconds()
	added := elapsed * r.RPS
	b.tokens += added
	if b.tokens > float64(r.Burst) {
		b.tokens = float64(r.Burst)
	}
	b.last = now
}

// evictOldest removes the bucket with the oldest last-refill time.
func (l *Limiter) evictOldest() {
	var oldestKey string
	var oldest time.Time
	for k, b := range l.buckets {
		if oldestKey == "" || b.last.Before(oldest) {
			oldestKey, oldest = k, b.last
		}
	}
	if oldestKey != "" {
		delete(l.buckets, oldestKey)
	}
}

// Janitor periodically evicts buckets idle for longer than idleTTL.
func (l *Limiter) Janitor(idleTTL time.Duration) func() {
	stop := make(chan struct{})
	go func() {
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
			}
			l.mu.Lock()
			cutoff := l.now().Add(-idleTTL)
			for k, b := range l.buckets {
				if b.last.Before(cutoff) {
					delete(l.buckets, k)
				}
			}
			l.mu.Unlock()
		}
	}()
	return func() { close(stop) }
}

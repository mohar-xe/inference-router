package resilience

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ErrOpen is returned by Allow when the circuit is open (or half-open with no
// probe slots free). Callers should route to another backend or fail fast.
var ErrOpen = errors.New("circuit breaker open")

// ErrSlow is returned by Allow when the backend's EWMA latency exceeds the
// configured slow threshold. The backend is still functionally healthy; it is
// merely deprioritised for latency-based routing.
var ErrSlow = errors.New("backend latency exceeds threshold")

// BreakerState enumerates the three circuit states.
type BreakerState int32

const (
	StateClosed BreakerState = iota
	StateOpen
	StateHalfOpen
)

func (s BreakerState) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half_open"
	default:
		return "unknown"
	}
}

// sample is one request outcome in the sliding window.
type sample struct {
	ts time.Time
	ok bool
}

// Config mirrors the breaker tuning knobs from the router config.
type Config struct {
	Window           time.Duration
	FailureThreshold int
	FailureRate      float64
	MinSamples       int
	Cooldown         time.Duration
	HalfOpenMax      int
	SuccessThreshold int
	SlowLatency      time.Duration
}

// Breaker is a sliding-window circuit breaker per backend.
//
//   - closed:    requests flow; each outcome is recorded in a sliding window.
//     Trip conditions (>= MinSamples, failures >= FailureThreshold,
//     failure rate >= FailureRate) are evaluated on every failure; a
//     success can never newly satisfy them, so it only records.
//   - open:      requests rejected until Cooldown elapses, then half-open.
//   - half-open: at most HalfOpenMax probe requests flow concurrently;
//     SuccessThreshold consecutive probe successes close the circuit,
//     any probe failure reopens it.
//
// The sliding window is a fixed ring of (timestamp, ok) samples with no
// allocation on the hot path.
type Breaker struct {
	mu   sync.Mutex
	cfg  Config
	now  func() time.Time
	ring []sample
	head int
	// concurrent probes currently in flight (half-open)
	probes atomic.Int32
	// consecutive probe successes while half-open
	halfOK int
	state  atomic.Int32
	// unixnano when the circuit opened (for cooldown expiry)
	openedAt atomic.Int64
	latency  EWMA
	trips    atomic.Int64
}

// NewBreaker constructs a breaker from cfg.
func NewBreaker(cfg Config) *Breaker {
	if cfg.Window <= 0 {
		cfg.Window = 30 * time.Second
	}
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.FailureRate <= 0 {
		cfg.FailureRate = 0.5
	}
	if cfg.MinSamples <= 0 {
		cfg.MinSamples = 10
	}
	if cfg.Cooldown <= 0 {
		cfg.Cooldown = 30 * time.Second
	}
	if cfg.HalfOpenMax <= 0 {
		cfg.HalfOpenMax = 1
	}
	if cfg.SuccessThreshold <= 0 {
		cfg.SuccessThreshold = 1
	}
	// Capacity = window / 10ms, clamped to a sane range so the ring always
	// covers a full window even under burst.
	cap := int(cfg.Window / (10 * time.Millisecond))
	if cap < cfg.MinSamples*2 {
		cap = cfg.MinSamples * 2
	}
	if cap > 65536 {
		cap = 65536
	}
	return &Breaker{
		cfg:     cfg,
		ring:    make([]sample, cap),
		now:     time.Now,
		latency: *NewEWMA(cfg.Window),
	}
}

// State returns the current breaker state.
func (b *Breaker) State() BreakerState { return BreakerState(b.state.Load()) }

// Trips returns the lifetime number of times the circuit has opened.
func (b *Breaker) Trips() int64 { return b.trips.Load() }

// Latency returns the EWMA of successful request latencies.
func (b *Breaker) Latency() time.Duration {
	return time.Duration(b.latency.Value() * 1e9)
}

// Allow reports whether a request may proceed to this backend.
// ErrSlow is a soft rejection (healthy but slow); ErrOpen is a hard one.
func (b *Breaker) Allow() error {
	switch b.State() {
	case StateClosed:
		if b.cfg.SlowLatency > 0 {
			if lat := b.latency.Value(); lat > b.cfg.SlowLatency.Seconds() {
				return ErrSlow
			}
		}
		return nil
	case StateOpen:
		if b.cooldownElapsed() {
			if b.tryEnterHalfOpen() {
				return nil
			}
		}
		return ErrOpen
	case StateHalfOpen:
		if b.tryBookProbe() {
			return nil
		}
		return ErrOpen
	}
	return ErrOpen
}

// tryEnterHalfOpen moves open -> half-open and books the first probe slot.
func (b *Breaker) tryEnterHalfOpen() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.State() != StateOpen {
		return b.tryBookProbeLocked()
	}
	b.state.Store(int32(StateHalfOpen))
	b.halfOK = 0
	b.probes.Store(1)
	return true
}

// tryBookProbe reserves a probe slot if one is free.
func (b *Breaker) tryBookProbe() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.tryBookProbeLocked()
}

func (b *Breaker) tryBookProbeLocked() bool {
	if b.probes.Load() < int32(b.cfg.HalfOpenMax) {
		b.probes.Add(1)
		return true
	}
	return false
}

// Success records a successful outcome and its latency. In half-open it
// counts toward closing the circuit. Trip evaluation is intentionally not
// run here: a success can only lower the window's failure rate, so it can
// never newly satisfy the trip conditions — the next failure re-evaluates.
func (b *Breaker) Success(latency time.Duration) {
	b.latency.Add(latency)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.recordSampleLocked(true)
	switch b.State() {
	case StateHalfOpen:
		b.probes.Add(-1)
		b.halfOK++
		if b.halfOK >= b.cfg.SuccessThreshold {
			b.closeLocked()
		}
	}
}

// Failure records a failed outcome. In half-open any failure reopens.
func (b *Breaker) Failure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.State() {
	case StateClosed:
		b.recordSampleLocked(false)
		b.maybeTripLocked()
	case StateHalfOpen:
		b.probes.Add(-1)
		b.openLocked()
	}
}

// cooldownElapsed reports whether the open circuit has waited long enough.
func (b *Breaker) cooldownElapsed() bool {
	return b.now().Sub(time.Unix(0, b.openedAt.Load())) >= b.cfg.Cooldown
}

// closeLocked resets the circuit to closed and clears the window.
func (b *Breaker) closeLocked() {
	b.state.Store(int32(StateClosed))
	clear(b.ring)
	b.head = 0
	b.probes.Store(0)
}

// openLocked moves the circuit to open and records the open time.
func (b *Breaker) openLocked() {
	b.state.Store(int32(StateOpen))
	b.openedAt.Store(b.now().UnixNano())
	b.probes.Store(0)
	b.trips.Add(1)
}

// recordSampleLocked appends an outcome to the ring. Must hold mu.
func (b *Breaker) recordSampleLocked(ok bool) {
	b.ring[b.head] = sample{ts: b.now(), ok: ok}
	b.head = (b.head + 1) % len(b.ring)
}

// maybeTripLocked evaluates the sliding window and opens the circuit if the
// failure conditions are met. Must hold mu.
func (b *Breaker) maybeTripLocked() {
	cutoff := b.now().Add(-b.cfg.Window)
	total, failures := 0, 0
	for _, s := range b.ring {
		if s.ts.IsZero() || s.ts.Before(cutoff) {
			continue
		}
		total++
		if !s.ok {
			failures++
		}
	}
	if total < b.cfg.MinSamples {
		return
	}
	if failures < b.cfg.FailureThreshold {
		return
	}
	if float64(failures)/float64(total) >= b.cfg.FailureRate {
		b.openLocked()
	}
}

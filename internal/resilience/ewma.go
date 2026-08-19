package resilience

import (
	"math"
	"sync"
	"time"
)

// EWMA is a concurrent exponentially-weighted moving average of latency
// samples with time-based decay. It is a continuous-time EMA: each Add
// refreshes the estimate toward the sample with a decay factor that depends
// on the elapsed time (half-life H), and Value() applies idle decay so a
// stale peak does not linger forever. A mutex guards the small state; the
// cost is negligible next to the I/O of a request.
type EWMA struct {
	mu     sync.Mutex
	lambda float64 // ln(2) / halfLife, decay rate (per second)
	value  float64 // seconds
	last   int64   // unixNano of the previous update (0 when unset)
	set    bool
	now    func() time.Time // overridable clock
}

// NewEWMA returns an EWMA whose estimate decays to half after halflife time.
func NewEWMA(halflife time.Duration) *EWMA {
	h := float64(halflife) / 1e9
	if h <= 0 {
		h = 1
	}
	return &EWMA{lambda: math.Ln2 / h}
}

// setClock overrides the clock used for time base (tests only).
func (e *EWMA) setClock(now func() time.Time) {
	if now != nil {
		e.now = now
	}
}

func (e *EWMA) nowNano() int64 {
	if e.now != nil {
		return e.now().UnixNano()
	}
	return time.Now().UnixNano()
}

// Add folds sample (latency duration) into the estimate.
func (e *EWMA) Add(sample time.Duration) {
	s := float64(sample) / 1e9
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.nowNano()
	if !e.set {
		e.value = s
		e.last = now
		e.set = true
		return
	}
	dt := float64(now-e.last) / 1e9
	if dt < 0 {
		dt = 0
	}
	decay := math.Exp(-e.lambda * dt)
	e.value = e.value*decay + s*(1-decay)
	e.last = now
}

// Value returns the current estimate in seconds after applying idle decay.
func (e *EWMA) Value() float64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.set {
		return 0
	}
	now := e.nowNano()
	if dt := float64(now-e.last) / 1e9; dt > 0 {
		e.value *= math.Exp(-e.lambda * dt)
		e.last = now
		if e.value < 1e-12 {
			e.value = 0
		}
	}
	return e.value
}

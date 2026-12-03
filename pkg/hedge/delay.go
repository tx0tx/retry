package hedge

import (
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Delay decides how long a hedged call waits for an attempt before launching the next one. Implementations
// must be safe for concurrent use and must not block. One that also implements interface{ Validate() error }
// is validated by New, so a bad configuration fails at startup.
type Delay interface {
	// Next is the wait, after launching an attempt, before the next hedge. It must be positive.
	Next() time.Duration
	// Observe reports the latency of a call that succeeded, measured from the call's first attempt. A fixed
	// delay ignores it; a learned one uses it.
	Observe(latency time.Duration)
}

type fixed time.Duration

// Fixed hedges after exactly d without an answer. d must be positive.
func Fixed(d time.Duration) Delay { return fixed(d) }

func (f fixed) Next() time.Duration { return time.Duration(f) }
func (fixed) Observe(time.Duration) {}
func (f fixed) String() string      { return fmt.Sprintf("after %v", time.Duration(f)) }

func (f fixed) Validate() error {
	if f <= 0 {
		return fmt.Errorf("%w: fixed delay must be positive, got %v", ErrInvalid, time.Duration(f))
	}
	return nil
}

const (
	minQuantileWindow = 10
	maxQuantileWindow = 1 << 16
	warmup            = 20 // samples needed before the learned value is used, or the whole window if smaller
)

// quantile learns the delay as a quantile of the latencies of the last window successful calls.
type quantile struct {
	q        float64
	window   int
	fallback time.Duration
	err      error

	every      int // recompute after this many observations
	minSamples int
	cached     atomic.Int64 // the learned delay; 0 until warmed up

	mu      sync.Mutex
	ring    []time.Duration
	scratch []time.Duration
	n       int // observations so far
}

// Quantile hedges after the q-quantile (for example 0.95) of the latencies of the last window successful
// calls, so roughly the slowest 1-q of calls get a hedge. Until enough calls have been seen it uses fallback.
// q must be in (0, 1), window in [10, 65536] and fallback positive.
func Quantile(q float64, window int, fallback time.Duration) Delay {
	d := &quantile{q: q, window: window, fallback: fallback}
	switch {
	case !(q > 0 && q < 1):
		d.err = fmt.Errorf("%w: quantile must be in (0, 1), got %v", ErrInvalid, q)
	case window < minQuantileWindow || window > maxQuantileWindow:
		d.err = fmt.Errorf("%w: quantile window must be in [%d, %d], got %d", ErrInvalid, minQuantileWindow, maxQuantileWindow, window)
	case fallback <= 0:
		d.err = fmt.Errorf("%w: fallback delay must be positive, got %v", ErrInvalid, fallback)
	}
	if d.err != nil {
		return d
	}
	d.every = max(1, window/16)
	d.minSamples = min(window, warmup)
	d.ring = make([]time.Duration, window)
	d.scratch = make([]time.Duration, window)
	return d
}

func (d *quantile) Validate() error { return d.err }

func (d *quantile) String() string {
	return fmt.Sprintf("after the p%g of the last %d calls (%v until learned)", d.q*100, d.window, d.fallback)
}

func (d *quantile) Next() time.Duration {
	if v := d.cached.Load(); v > 0 {
		return time.Duration(v)
	}
	return d.fallback
}

func (d *quantile) Observe(latency time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ring[d.n%d.window] = max(latency, 0)
	d.n++
	if d.n < d.minSamples || d.n%d.every != 0 {
		return
	}
	s := d.scratch[:min(d.n, d.window)]
	copy(s, d.ring)
	slices.Sort(s)
	d.cached.Store(int64(quantileOf(s, d.q)))
}

// quantileOf is the nearest-rank q-quantile of sorted: the smallest element with at least a q share of the
// samples at or below it. It is 0 for no samples.
func quantileOf(sorted []time.Duration, q float64) time.Duration {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	rank := int(math.Ceil(q*float64(n))) - 1
	return sorted[min(max(rank, 0), n-1)]
}

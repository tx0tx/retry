// Package backoff computes retry delays. Strategies are pure functions of the retry number (and, for
// decorrelated jitter, the previous delay), so they are immutable, shareable and cheap to test.
package backoff

import (
	"errors"
	"fmt"
	"iter"
	"math"
	"time"

	"github.com/tx0tx/retry/internal/randx"
)

// Backoff decides how long to wait before a retry.
//
// retry is the zero-based index of the retry being scheduled: 0 is the wait before the first retry. prev is
// the delay used for the previous retry (zero for the first) and only decorrelated jitter reads it.
// Implementations must return a non-negative duration and must be safe for concurrent use.
type Backoff interface {
	Delay(retry int, prev time.Duration) time.Duration
}

// Bounded is implemented by strategies that can state the range of Delay for a given retry.
type Bounded interface {
	// Bounds returns the lowest and highest value Delay can return for retry.
	Bounds(retry int) (time.Duration, time.Duration)
}

// Validator is implemented by strategies whose configuration can be invalid. Constructors that accept a
// Backoff (for example retry.New) call it.
type Validator interface {
	Validate() error
}

// ErrInvalid is wrapped by every configuration error from this package.
var ErrInvalid = errors.New("backoff: invalid configuration")

// Bounds returns the range (lo, hi) of b.Delay(retry, _). A strategy that does not implement Bounded is reported as
// [0, math.MaxInt64].
func Bounds(b Backoff, retry int) (time.Duration, time.Duration) {
	if bb, ok := b.(Bounded); ok {
		return bb.Bounds(retry)
	}
	return 0, math.MaxInt64
}

// Plan yields the best and worst case delay of the first n retries, without waiting.
func Plan(b Backoff, n int) iter.Seq2[int, [2]time.Duration] {
	return func(yield func(int, [2]time.Duration) bool) {
		for i := range n {
			lo, hi := Bounds(b, i)
			if !yield(i, [2]time.Duration{lo, hi}) {
				return
			}
		}
	}
}

type jitterKind uint8

const (
	jitterNone jitterKind = iota
	jitterFull
	jitterEqual
	jitterDecorrelated
)

// Builder is an exponential strategy under construction. Every method returns a modified copy, so a Builder
// is a value that can be shared and extended freely. The zero Builder is invalid.
type Builder struct {
	base, limit, floor time.Duration
	factor             float64
	jitter             jitterKind
}

// Exponential starts a strategy whose delay before retry i is base * factor^i. The default has no cap and no
// jitter; add them with Cap and one of the jitter methods.
func Exponential(base time.Duration, factor float64) Builder {
	return Builder{base: base, factor: factor}
}

// Cap limits the delay before jitter is applied (and after it for decorrelated jitter).
func (b Builder) Cap(d time.Duration) Builder { b.limit = d; return b }

// Floor raises every delay, after jitter, to at least d.
func (b Builder) Floor(d time.Duration) Builder { b.floor = d; return b }

// FullJitter draws the delay uniformly from [0, exponential delay].
func (b Builder) FullJitter() Builder { b.jitter = jitterFull; return b }

// EqualJitter draws the delay uniformly from [exponential delay / 2, exponential delay].
func (b Builder) EqualJitter() Builder { b.jitter = jitterEqual; return b }

// Decorrelated draws the delay uniformly from [base, 3 * previous delay], limited by Cap.
func (b Builder) Decorrelated() Builder { b.jitter = jitterDecorrelated; return b }

// Validate reports a non-positive base, a factor below 1, or a negative cap or floor.
func (b Builder) Validate() error {
	switch {
	case b.base <= 0:
		return fmt.Errorf("%w: base must be positive, got %v", ErrInvalid, b.base)
	case b.factor < 1 || math.IsNaN(b.factor) || math.IsInf(b.factor, 0):
		return fmt.Errorf("%w: factor must be finite and at least 1, got %v", ErrInvalid, b.factor)
	case b.limit < 0 || b.floor < 0:
		return fmt.Errorf("%w: cap and floor must not be negative", ErrInvalid)
	case b.limit > 0 && b.floor > b.limit:
		return fmt.Errorf("%w: floor %v exceeds cap %v", ErrInvalid, b.floor, b.limit)
	}
	return nil
}

// Delay implements Backoff.
func (b Builder) Delay(retry int, prev time.Duration) time.Duration {
	if b.jitter == jitterDecorrelated {
		return b.decorrelated(prev, randx.Int64N)
	}
	hi := b.ceiling(retry)
	return max(jittered(b.jitter, hi, randx.Int64N), b.floor)
}

// Bounds implements Bounded.
func (b Builder) Bounds(retry int) (time.Duration, time.Duration) {
	if b.jitter == jitterDecorrelated {
		hi := b.limit
		if hi <= 0 {
			hi = math.MaxInt64
		}
		return max(min(b.base, hi), b.floor), max(hi, b.floor)
	}
	hi := b.ceiling(retry)
	var lo time.Duration
	switch b.jitter {
	case jitterFull:
	case jitterEqual:
		lo = hi / 2
	case jitterNone, jitterDecorrelated:
		lo = hi
	}
	return max(lo, b.floor), max(hi, b.floor)
}

// ceiling is the capped exponential delay: the upper end of the jitter range.
func (b Builder) ceiling(retry int) time.Duration {
	d := exponential(b.base, b.factor, retry)
	if b.limit > 0 {
		d = min(d, b.limit)
	}
	return d
}

func (b Builder) decorrelated(prev time.Duration, rnd func(int64) int64) time.Duration {
	hi := mulSat(max(prev, b.base), 3)
	if b.limit > 0 {
		hi = min(hi, b.limit)
	}
	lo := min(b.base, hi)
	d := lo
	d += time.Duration(upTo(int64(hi-lo), rnd))
	return max(d, b.floor)
}

// exponential returns base * factor^retry, saturating at math.MaxInt64 and never negative.
func exponential(base time.Duration, factor float64, retry int) time.Duration {
	if base <= 0 || retry < 0 {
		return 0
	}
	f := float64(base) * math.Pow(factor, float64(retry))
	if math.IsNaN(f) || f >= math.MaxInt64 {
		return math.MaxInt64
	}
	return time.Duration(f)
}

// mulSat is d*k saturating at math.MaxInt64; d and k are non-negative.
func mulSat(d time.Duration, k int64) time.Duration {
	if d <= 0 || k <= 0 {
		return 0
	}
	if d > math.MaxInt64/time.Duration(k) {
		return math.MaxInt64
	}
	return d * time.Duration(k)
}

// jittered applies kind to hi using rnd, which returns a uniform value in [0, n). The result is within
// [0, hi].
func jittered(kind jitterKind, hi time.Duration, rnd func(int64) int64) time.Duration {
	if hi <= 0 {
		return 0
	}
	switch kind {
	case jitterFull:
		return time.Duration(upTo(int64(hi), rnd))
	case jitterEqual:
		half := hi / 2
		return half + time.Duration(upTo(int64(hi-half), rnd))
	case jitterNone, jitterDecorrelated:
	}
	return hi
}

// upTo returns a uniform value in [0, n] (the top of the range is excluded only for n == math.MaxInt64, where
// n+1 would overflow).
func upTo(n int64, rnd func(int64) int64) int64 {
	if n == math.MaxInt64 {
		return rnd(math.MaxInt64)
	}
	return rnd(n + 1)
}

type constant time.Duration

// Constant waits d before every retry.
func Constant(d time.Duration) Backoff { return constant(d) }

func (c constant) Delay(int, time.Duration) time.Duration    { return max(time.Duration(c), 0) }
func (c constant) Bounds(int) (time.Duration, time.Duration) { return c.Delay(0, 0), c.Delay(0, 0) }

func (c constant) Validate() error {
	if c < 0 {
		return fmt.Errorf("%w: constant delay must not be negative, got %v", ErrInvalid, time.Duration(c))
	}
	return nil
}

type linear time.Duration

// Linear waits step * (retry+1) before retry number retry.
func Linear(step time.Duration) Backoff { return linear(step) }

func (l linear) Delay(retry int, _ time.Duration) time.Duration {
	if l <= 0 || retry < 0 {
		return 0
	}
	return mulSat(time.Duration(l), int64(retry)+1)
}

func (l linear) Bounds(retry int) (time.Duration, time.Duration) {
	return l.Delay(retry, 0), l.Delay(retry, 0)
}

func (l linear) Validate() error {
	if l <= 0 {
		return fmt.Errorf("%w: linear step must be positive, got %v", ErrInvalid, time.Duration(l))
	}
	return nil
}

type schedule []time.Duration

// Schedule waits ds[i] before retry i and repeats the last entry once the list runs out. The slice is copied.
func Schedule(ds ...time.Duration) Backoff { return schedule(append([]time.Duration(nil), ds...)) }

func (s schedule) Delay(retry int, _ time.Duration) time.Duration {
	if len(s) == 0 || retry < 0 {
		return 0
	}
	return max(s[min(retry, len(s)-1)], 0)
}

func (s schedule) Bounds(retry int) (time.Duration, time.Duration) {
	return s.Delay(retry, 0), s.Delay(retry, 0)
}

func (s schedule) Validate() error {
	if len(s) == 0 {
		return fmt.Errorf("%w: schedule needs at least one delay", ErrInvalid)
	}
	for _, d := range s {
		if d < 0 {
			return fmt.Errorf("%w: schedule delay must not be negative, got %v", ErrInvalid, d)
		}
	}
	return nil
}

// Package budget limits how much extra load retries may add. A budget is owned by a long-lived stage and
// shared by every call through it; sharing one across stages or pipelines is explicit.
package budget

import (
	"errors"
	"fmt"
	"math"
	"sync/atomic"
)

// Budget gates retries. Implementations must be safe for concurrent use and must not block or allocate.
type Budget interface {
	// Request records that a first attempt happened (a deposit).
	Request()
	// AllowRetry reports whether one retry may be made now, spending a token if it may.
	AllowRetry() bool
	// Result is optional feedback about an attempt's outcome. Ratio ignores it; GRPCStyle throttles on it.
	Result(ok bool)
}

// ErrInvalid is wrapped by every configuration error from this package.
var ErrInvalid = errors.New("budget: invalid configuration")

// Must returns b, or panics if err is not nil. It is meant for package-level variables.
func Must(b Budget, err error) Budget {
	if err != nil {
		panic(err)
	}
	return b
}

// unit is the fixed-point scale: tokens are counted in millionths so a small ratio still deposits.
const unit = 1_000_000

// minRatio is the smallest ratio whose deposit is at least one fixed-point unit.
const minRatio = 1.0 / unit

type ratioBudget struct {
	deposit int64 // fixed-point tokens added per request, rounded down so the bound is never exceeded
	ceiling int64 // fixed-point capacity: burst tokens
	tokens  atomic.Int64
}

// Ratio allows retries <= ratio*requests + burst: the SRE-book 10% rule (ratio 0.1) plus a burst allowance.
// The budget starts full. ratio must be in [1e-6, 1] and burst at least 1.
func Ratio(ratio float64, burst int) (Budget, error) {
	switch {
	case math.IsNaN(ratio) || ratio < minRatio || ratio > 1:
		return nil, fmt.Errorf("%w: ratio must be in [%g, 1], got %v", ErrInvalid, minRatio, ratio)
	case burst < 1 || burst > math.MaxInt32:
		return nil, fmt.Errorf("%w: burst must be in [1, %d], got %d", ErrInvalid, math.MaxInt32, burst)
	}
	r := &ratioBudget{deposit: int64(ratio * unit), ceiling: int64(burst) * unit}
	r.tokens.Store(r.ceiling)
	return r, nil
}

func (r *ratioBudget) Request() {
	for {
		old := r.tokens.Load()
		if next := credit(old, r.deposit, r.ceiling); next == old || r.tokens.CompareAndSwap(old, next) {
			return
		}
	}
}

func (r *ratioBudget) AllowRetry() bool {
	for {
		old := r.tokens.Load()
		next, ok := debit(old)
		if !ok {
			return false
		}
		if r.tokens.CompareAndSwap(old, next) {
			return true
		}
	}
}

func (*ratioBudget) Result(bool) {}

// credit is the pure deposit step: tokens + amount, capped at ceiling.
func credit(tokens, amount, ceiling int64) int64 { return min(tokens+amount, ceiling) }

// debit is the pure withdrawal step: one whole token, or refusal.
func debit(tokens int64) (int64, bool) {
	if tokens < unit {
		return tokens, false
	}
	return tokens - unit, true
}

type grpcStyle struct {
	step    int64 // fixed-point increment per success
	ceiling int64
	tokens  atomic.Int64
}

// GRPCStyle follows the gRPC client-retry (A6) token throttle: the bucket starts at maxTokens, every failure
// removes one token (not below zero), every success adds ratio tokens (not above maxTokens), and retries are
// refused while the bucket is at or below half full. AllowRetry does not spend a token; Result does the
// accounting, so callers must report outcomes. maxTokens must be at least 1 and ratio positive and finite.
func GRPCStyle(maxTokens, ratio float64) (Budget, error) {
	switch {
	case math.IsNaN(maxTokens) || maxTokens < 1 || maxTokens > math.MaxInt32:
		return nil, fmt.Errorf("%w: maxTokens must be in [1, %d], got %v", ErrInvalid, math.MaxInt32, maxTokens)
	case math.IsNaN(ratio) || ratio < minRatio || ratio > maxTokens:
		return nil, fmt.Errorf("%w: ratio must be in [%g, maxTokens], got %v", ErrInvalid, minRatio, ratio)
	}
	g := &grpcStyle{step: int64(ratio * unit), ceiling: int64(maxTokens * unit)}
	g.tokens.Store(g.ceiling)
	return g, nil
}

func (*grpcStyle) Request() {}

func (g *grpcStyle) AllowRetry() bool { return g.tokens.Load() > g.ceiling/2 }

func (g *grpcStyle) Result(ok bool) {
	for {
		old := g.tokens.Load()
		var next int64
		if ok {
			next = credit(old, g.step, g.ceiling)
		} else {
			next = max(old-unit, 0)
		}
		if next == old || g.tokens.CompareAndSwap(old, next) {
			return
		}
	}
}

type unlimited struct{}

// Unlimited never refuses a retry. It is the greppable opt-out of the default budget.
func Unlimited() Budget { return unlimited{} }

func (unlimited) Request()         {}
func (unlimited) AllowRetry() bool { return true }
func (unlimited) Result(bool)      {}

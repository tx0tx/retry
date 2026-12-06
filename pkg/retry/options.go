package retry

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/breaker"
	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/bulkhead"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
	"github.com/tx0tx/retry/internal/slogobs"
)

const (
	defaultMaxAttempts = 3
	hardMaxAttempts    = 10
	defaultMaxHinted   = 30 * time.Second
	defaultBackoffBase = 100 * time.Millisecond
	defaultBackoffMax  = 10 * time.Second
	defaultBudgetRatio = 0.1
	defaultBudgetBurst = 10
	breakerWindow      = 10 * time.Second
	breakerJitter      = 0.2
)

// config is what the options fill in; zero fields mean the defaults.
type config struct {
	name        string
	attempts    int
	backoff     backoff.Backoff
	classifier  failure.Classifier
	budget      budget.Budget
	ratio       float64 // the budget ratio; also sizes the private budget of a hedge
	maxElapsed  time.Duration
	maxHinted   time.Duration
	nested      nested
	timeout     time.Duration
	stableAfter time.Duration // Forever only

	breaker   *breakerConfig
	bulkhead  *bulkheadConfig
	hedge     time.Duration
	hedgeSet  bool
	idemp     bool
	stacking  bool
	observers []resilience.Observer

	err error // the first invalid option
}

func (c *config) failf(format string, args ...any) {
	if c.err == nil {
		c.err = fmt.Errorf(format, args...) //nolint:err113 // a message for a panic, built from the option's arguments
	}
}

// Option configures a Policy; see New. Options are applied in order and the last of a kind wins.
type Option func(*config)

// Name names the policy in events and logs, which tell the dependencies of a service apart: the retry stage is
// called name, the others name.breaker, name.bulkhead and name.hedge. The default is "retry", "breaker",
// "bulkhead" and "hedge".
func Name(name string) Option { return func(c *config) { c.name = name } }

// Attempts sets the total number of calls of the operation, the first one included, from 1 to 10. One
// disables retrying. The default is 3.
func Attempts(n int) Option {
	return func(c *config) {
		if n < 1 || n > hardMaxAttempts {
			c.failf("retry.Attempts: must be in [1, %d], got %d", hardMaxAttempts, n)
			return
		}
		c.attempts = n
	}
}

// Backoff sets the wait between attempts: exponential from base, doubling each time and capped at max, with
// full jitter (a random wait between zero and the cap of that step, which spreads out clients that failed
// together). The default is Backoff(100*time.Millisecond, 10*time.Second).
func Backoff(base, ceiling time.Duration) Option {
	return func(c *config) {
		if base <= 0 || ceiling < base {
			c.failf("retry.Backoff: need 0 < base <= max, got base %v and max %v", base, ceiling)
			return
		}
		c.backoff = backoff.Exponential(base, 2).Cap(ceiling).FullJitter()
	}
}

// NoBackoff retries at once, with no wait between attempts. Use it in tests and for retries that stay inside
// the process, where there is nothing to give time to recover. Backoff itself still rejects a zero base, so
// a zero cannot sneak in by accident.
func NoBackoff() Option { return func(c *config) { c.backoff = backoff.Constant(0) } }

// Timeout bounds each attempt: its context ends after d, and an attempt that ran out of time is retried like
// any other failure. It bounds one attempt, not the whole call; bound that with the context you pass to Do or
// Run. The default is no per-attempt timeout.
//
// The attempt's context is canceled when the operation returns, so read a response body inside the operation.
func Timeout(d time.Duration) Option {
	return func(c *config) {
		if d <= 0 {
			c.failf("retry.Timeout: must be positive, got %v", d)
			return
		}
		c.timeout = d
	}
}

// Budget limits retries to about ratio of the calls through the policy, in (0, 1], plus a burst of 10, so a
// failing dependency is not hit with a multiple of its normal load. The default is Budget(0.1). A retry the
// budget refuses is not made; the call fails with an error that matches ErrBudget.
//
// A hedge, if there is one, draws from its own budget of the same ratio.
func Budget(ratio float64) Option {
	return func(c *config) {
		b, err := budget.Ratio(ratio, defaultBudgetBurst)
		if err != nil {
			c.failf("retry.Budget: %v", err)
			return
		}
		c.budget, c.ratio = b, ratio
	}
}

// NoBudget removes the retry budget, so only Attempts limits retries. Use it when the dependency has its own
// protection, not to make a failing dependency's problem bigger.
func NoBudget() Option { return func(c *config) { c.budget = budget.Unlimited() } }

// If decides which errors are retried: those for which fn returns true. The default retries every error
// except the ending of the caller's context and errors marked with Permanent. An error marked with Permanent
// or After keeps its mark whatever fn says, and an error from an open breaker or a full bulkhead is never
// retried. fn must be safe for concurrent use and must not block.
func If(fn func(err error) bool) Option {
	return func(c *config) {
		if fn == nil {
			c.failf("retry.If: nil func")
			return
		}
		c.classifier = failure.FromPredicate(fn)
	}
}

// Idempotent declares that running the operation more than once, even at the same time, is safe. Hedge
// requires it.
func Idempotent() Option { return func(c *config) { c.idemp = true } }

// Hedge starts a second attempt in parallel when the first has not answered within after, and takes the
// first success, which cuts tail latency at the price of extra load. It requires Idempotent, and its extra
// attempts are limited by a budget of their own (see Budget). At most two attempts run at once, and a retry
// inside a hedged attempt does not retry again.
//
// Hedging multiplies attempts: with Attempts(3), a call can start up to 6. Combinations above 6 attempts per
// call are refused by New unless AllowStacking is given.
func Hedge(after time.Duration) Option {
	return func(c *config) {
		if after <= 0 {
			c.failf("retry.Hedge: delay must be positive, got %v", after)
			return
		}
		c.hedge, c.hedgeSet = after, true
	}
}

// AllowStacking lifts the cap of 6 on the worst-case number of attempts per call (Attempts times the hedge's
// 2), for a policy that really means to stack retry and hedging.
func AllowStacking() Option { return func(c *config) { c.stacking = true } }

// OnRetry calls fn each time a retry is scheduled, before the wait, with the error that caused it. fn must
// not block and must not panic; a panic is logged once and ignored.
func OnRetry(fn func(Event)) Option {
	return func(c *config) {
		if fn == nil {
			c.failf("retry.OnRetry: nil func")
			return
		}
		c.observers = append(c.observers, observerFunc(func(_ context.Context, e resilience.Event) {
			if e.Kind == resilience.RetryScheduled {
				fn(newEvent(e))
			}
		}))
	}
}

// Slog logs retries, retry budget refusals, breaker transitions, rejections and giving up to logger, or to
// slog.Default() when logger is nil. A call that succeeds at the first attempt logs nothing.
func Slog(logger *slog.Logger) Option {
	return func(c *config) { c.observers = append(c.observers, slogobs.New(logger)) }
}

// Observe calls fn for every event of the policy: attempts, retries, breaker transitions, rejections, hedges
// and giving up. It is the hook that metrics and tracing adapters such as retryotel use. fn must not block
// and must not panic; a panic is logged once and ignored.
func Observe(fn func(context.Context, Event)) Option {
	return func(c *config) {
		if fn == nil {
			c.failf("retry.Observe: nil func")
			return
		}
		c.observers = append(c.observers, observerFunc(func(ctx context.Context, e resilience.Event) { fn(ctx, newEvent(e)) }))
	}
}

// Test-only options for the retry stage; the public ones above build on the same fields.

func withBackoff(b backoff.Backoff) Option       { return func(c *config) { c.backoff = b } }
func withBudget(b budget.Budget) Option          { return func(c *config) { c.budget = b } }
func withClassifier(f failure.Classifier) Option { return func(c *config) { c.classifier = f } }
func withMaxElapsed(d time.Duration) Option      { return func(c *config) { c.maxElapsed = d } }
func withMaxHinted(d time.Duration) Option       { return func(c *config) { c.maxHinted = d } }
func withNested(n nested) Option                 { return func(c *config) { c.nested = n } }

// BreakerOption configures the circuit breaker of Breaker.
type BreakerOption func(*[]breaker.Option)

type breakerConfig struct{ opts []breaker.Option }

// Breaker adds a circuit breaker that stops calling a dependency that keeps failing, so it can recover and
// callers fail fast with ErrOpen instead of piling up. It sits inside the retry, so every attempt is judged
// on its own. The breaker counts failures the way If classifies them: errors that are not retried (Permanent,
// or rejected by If) are not evidence of an unhealthy dependency and are ignored, and so are calls the
// caller canceled.
//
// With no options it trips at a failure rate of 50% over the last 10 seconds, once there are 20 calls, stays
// open for about 10 seconds, then lets one probe call through.
func Breaker(opts ...BreakerOption) Option {
	return func(c *config) {
		var bo []breaker.Option
		for _, o := range opts {
			if o == nil {
				c.failf("retry.Breaker: nil BreakerOption")
				return
			}
			o(&bo)
		}
		c.breaker = &breakerConfig{opts: bo}
	}
}

// FailureRate trips the breaker when at least rate, in (0, 1], of the calls in the last 10 seconds failed,
// once the window holds minCalls calls.
func FailureRate(rate float64, minCalls int) BreakerOption {
	return func(o *[]breaker.Option) { *o = append(*o, breaker.WithFailureRate(rate, minCalls, breakerWindow)) }
}

// ConsecutiveFailures trips the breaker after n failures in a row.
func ConsecutiveFailures(n int) BreakerOption {
	return func(o *[]breaker.Option) { *o = append(*o, breaker.WithConsecutiveFailures(n)) }
}

// OpenFor sets how long the breaker stays open before it lets a probe through, with 20% jitter so a fleet does
// not probe in lockstep. A failed probe doubles it, up to eight times. The default is 10 seconds.
func OpenFor(d time.Duration) BreakerOption {
	return func(o *[]breaker.Option) { *o = append(*o, breaker.WithOpenFor(d, breakerJitter)) }
}

// BulkheadOption configures the bulkhead of Bulkhead.
type BulkheadOption func(*[]bulkhead.Option)

type bulkheadConfig struct {
	limit int
	opts  []bulkhead.Option
}

// Bulkhead limits how many calls run at once through the policy, so one slow dependency cannot take every
// goroutine of the caller with it. A call that finds the limit reached is shed at once with ErrFull, unless
// Queue lets it wait. It sits inside the breaker.
func Bulkhead(limit int, opts ...BulkheadOption) Option {
	return func(c *config) {
		var bo []bulkhead.Option
		for _, o := range opts {
			if o == nil {
				c.failf("retry.Bulkhead: nil BulkheadOption")
				return
			}
			o(&bo)
		}
		c.bulkhead = &bulkheadConfig{limit: limit, opts: bo}
	}
}

// Queue lets up to n calls wait, first in first out, for a slot when the limit is reached. A call that finds
// the queue full is shed at once. A waiting call stops waiting when its context ends.
func Queue(n int) BulkheadOption {
	return func(o *[]bulkhead.Option) { *o = append(*o, bulkhead.WithQueue(n)) }
}

// MaxWait sheds a queued call that has waited d without getting a slot. It needs Queue.
func MaxWait(d time.Duration) BulkheadOption {
	return func(o *[]bulkhead.Option) { *o = append(*o, bulkhead.WithMaxWait(d)) }
}

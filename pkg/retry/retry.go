package retry

import (
	"context"
	"fmt"

	"github.com/tx0tx/retry/internal/breaker"
	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/bulkhead"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/hedge"
	"github.com/tx0tx/retry/internal/resilience"
)

// Policy is a configured retry policy: the retry stage with its budget, plus whichever of the timeout,
// breaker, bulkhead and hedge were asked for. It is immutable and safe for concurrent use, and its budget
// and breaker state are shared by every call, so build one per dependency at startup and keep it.
type Policy struct {
	p *resilience.Pipeline
}

// defaultPolicy is the policy of Do. Its budget is shared by every caller of Do in the process.
var defaultPolicy = New()

// New builds a policy from options. With none it makes up to three attempts with exponential backoff and full
// jitter, under a retry budget of 10%, and retries every error except the ending of the caller's context and
// errors marked with Permanent.
//
// New panics with a message that names the offending option if the options are invalid, in the style of
// regexp.MustCompile: an invalid policy is a bug in the program, found at startup. It never clamps a value
// silently.
//
// A policy that runs inside the operation of another one makes a single attempt, because retrying at every
// layer multiplies the load on a failing dependency.
func New(opts ...Option) *Policy {
	p, err := build(opts)
	if err != nil {
		panic("retry.New: " + err.Error())
	}
	return p
}

func build(opts []Option) (*Policy, error) {
	var c config
	for _, o := range opts {
		if o == nil {
			c.fail("nil Option")
			break
		}
		o(&c)
	}
	if c.err != nil {
		return nil, c.err
	}
	stages, err := c.stages()
	if err != nil {
		return nil, err
	}
	var ropts []resilience.Option
	if len(c.observers) > 0 {
		ropts = append(ropts, resilience.WithObserver(resilience.Multi(c.observers...)))
	}
	if c.stacking {
		ropts = append(ropts, resilience.AllowStacking())
	}
	p, err := resilience.NewWith(ropts, stages...)
	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}
	return &Policy{p: p}, nil
}

// stages assembles the pipeline, outermost first: retry, hedge, per-attempt timeout, breaker, bulkhead. The
// timeout is inside the retry and the hedge, so each attempt gets its own; the breaker is inside it, so every
// attempt is counted and a queue wait in the bulkhead counts against the attempt.
func (c *config) stages() ([]resilience.Stage, error) {
	cls := c.classifier
	if cls == nil {
		cls = classify
	}
	name := func(kind string) string {
		if c.name == "" {
			return kind
		}
		return c.name + "." + kind
	}
	if c.hedgeSet && !c.idemp {
		return nil, errNeedIdempotent
	}
	if c.ratio == 0 {
		c.ratio = defaultBudgetRatio
	}

	rs, err := newStage(&config{
		name: c.name, attempts: c.attempts, backoff: c.backoff, classifier: cls, budget: c.budget,
		maxElapsed: c.maxElapsed, maxHinted: c.maxHinted, nested: c.nested,
	})
	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}
	stages := []resilience.Stage{rs}

	if c.hedgeSet {
		hb, err := budget.Ratio(c.ratio, defaultBudgetBurst)
		if err != nil {
			return nil, fmt.Errorf("retry.Hedge: %w", err)
		}
		hs, err := hedge.New(hedge.Fixed(c.hedge), hedge.WithName(name("hedge")), hedge.WithBudget(hb),
			hedge.Idempotent(), hedge.WithClassifier(cls))
		if err != nil {
			return nil, fmt.Errorf("retry.Hedge: %w", err)
		}
		stages = append(stages, hs)
	}
	if c.timeout > 0 {
		ts, err := resilience.AttemptTimeout(c.timeout)
		if err != nil {
			return nil, fmt.Errorf("retry.Timeout: %w", err)
		}
		stages = append(stages, ts)
	}
	if c.breaker != nil {
		opts := append([]breaker.Option{breaker.WithName(name("breaker")), breaker.WithClassifier(cls)}, c.breaker.opts...)
		bs, err := breaker.New(opts...)
		if err != nil {
			return nil, fmt.Errorf("retry.Breaker: %w", err)
		}
		stages = append(stages, bs)
	}
	if c.bulkhead != nil {
		opts := append([]bulkhead.Option{bulkhead.WithName(name("bulkhead"))}, c.bulkhead.opts...)
		bs, err := bulkhead.New(c.bulkhead.limit, opts...)
		if err != nil {
			return nil, fmt.Errorf("retry.Bulkhead: %w", err)
		}
		stages = append(stages, bs)
	}
	return stages, nil
}

// errNeedIdempotent is the message of a Hedge without Idempotent.
var errNeedIdempotent = fmt.Errorf("retry.Hedge: the operation runs twice at once; declare that this is safe with retry.Idempotent()") //nolint:err113,perfsprint // a message for a panic

// retryAll accepts every error; the marks of Permanent and After are applied by failure.FromPredicate.
func retryAll(error) bool { return true }

// classify is the default classifier: everything is retried unless it is marked otherwise. The ending of the
// caller's context is handled by the stage before it asks.
var classify = failure.FromPredicate(retryAll)

// Do calls fn, and calls it again if it fails, under the default policy: up to three attempts with
// exponential backoff and full jitter, under a retry budget of 10%, retrying every error except the ending
// of ctx and errors marked with Permanent. It returns the value of the first success, or the zero value and
// an error that wraps the last error of fn; see Exhausted.
//
// The default policy, and with it the retry budget, is shared by every caller of Do in the process, so one
// failing dependency can use up the retries of the others. For anything that matters, build a policy per
// dependency with New and call DoWith.
func Do[T any](ctx context.Context, fn func(ctx context.Context) (T, error)) (T, error) {
	return DoWith(ctx, defaultPolicy, fn)
}

// DoWith is Do under the policy p, which it panics on if nil.
func DoWith[T any](ctx context.Context, p *Policy, fn func(ctx context.Context) (T, error)) (T, error) {
	if p == nil {
		panic("retry.DoWith: nil Policy")
	}
	return p.p.Do(ctx, fn)
}

// Run calls fn under the policy, for operations that return only an error. It makes no allocation when the
// first attempt succeeds.
func (p *Policy) Run(ctx context.Context, fn func(ctx context.Context) error) error {
	return p.p.Run(ctx, fn)
}

// Attempt describes one call of the operation, for RunAttempt.
type Attempt struct {
	Number int   // 1-based, counting retries and hedges in the order they started
	Retry  int   // 0 for the first call
	Hedged bool  // true for a speculative parallel attempt
	Prev   error // the error of the previous attempt; nil for the first
}

// RunAttempt is Run for operations that need to know which attempt this is, for example to send the attempt
// number on the wire. The transport adapters use it.
func (p *Policy) RunAttempt(ctx context.Context, fn func(ctx context.Context, a Attempt) error) error {
	return p.p.RunAttempt(ctx, func(ctx context.Context, a resilience.Attempt) error {
		return fn(ctx, Attempt{Number: a.Number, Retry: a.Retry, Hedged: a.Hedged, Prev: a.Prev})
	})
}

// Explain describes the stages of the policy and the worst-case number of calls per operation, without
// making a call. It is meant for logs at startup and for tests.
func (p *Policy) Explain() string { return p.p.Explain() }

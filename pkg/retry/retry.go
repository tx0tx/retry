package retry

import (
	"context"
	"errors"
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
			c.failf("nil Option")
			break
		}
		o(&c)
	}
	if c.err == nil && c.stableAfter != 0 {
		c.failf("retry.StableAfter applies only to Forever")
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
	if c.hedgeSet && !c.idemp {
		return nil, errNeedIdempotent
	}
	rs, err := newStage(&config{
		name: c.name, attempts: c.attempts, backoff: c.backoff, classifier: cls, budget: c.budget,
		maxElapsed: c.maxElapsed, maxHinted: c.maxHinted, nested: c.nested,
	})
	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}
	stages := []resilience.Stage{rs}
	for _, build := range []func(failure.Classifier) (resilience.Stage, error){c.hedgeStage, c.timeoutStage, c.breakerStage, c.bulkheadStage} {
		st, buildErr := build(cls)
		if buildErr != nil {
			return nil, buildErr
		}
		if st != nil {
			stages = append(stages, st)
		}
	}
	return stages, nil
}

// stageName is the stage name for kind: the policy's Name and the kind, or the kind alone.
func (c *config) stageName(kind string) string {
	if c.name == "" {
		return kind
	}
	return c.name + "." + kind
}

// The stage builders return a nil stage when their option was not given.

func (c *config) hedgeStage(cls failure.Classifier) (resilience.Stage, error) {
	if !c.hedgeSet {
		return nil, nil //nolint:nilnil // no stage is not an error
	}
	ratio := c.ratio
	if ratio == 0 {
		ratio = defaultBudgetRatio
	}
	hb, err := budget.Ratio(ratio, defaultBudgetBurst)
	if err != nil {
		return nil, fmt.Errorf("retry.Hedge: %w", err)
	}
	hs, err := hedge.New(hedge.Fixed(c.hedge), hedge.WithName(c.stageName("hedge")), hedge.WithBudget(hb),
		hedge.Idempotent(), hedge.WithClassifier(cls))
	if err != nil {
		return nil, fmt.Errorf("retry.Hedge: %w", err)
	}
	return hs, nil
}

func (c *config) timeoutStage(failure.Classifier) (resilience.Stage, error) {
	if c.timeout == 0 {
		return nil, nil //nolint:nilnil // no stage is not an error
	}
	ts, err := resilience.AttemptTimeout(c.timeout)
	if err != nil {
		return nil, fmt.Errorf("retry.Timeout: %w", err)
	}
	return ts, nil
}

func (c *config) breakerStage(cls failure.Classifier) (resilience.Stage, error) {
	if c.breaker == nil {
		return nil, nil //nolint:nilnil // no stage is not an error
	}
	opts := append([]breaker.Option{breaker.WithName(c.stageName("breaker")), breaker.WithClassifier(cls)}, c.breaker.opts...)
	bs, err := breaker.New(opts...)
	if err != nil {
		return nil, fmt.Errorf("retry.Breaker: %w", err)
	}
	return bs, nil
}

func (c *config) bulkheadStage(failure.Classifier) (resilience.Stage, error) {
	if c.bulkhead == nil {
		return nil, nil //nolint:nilnil // no stage is not an error
	}
	opts := append([]bulkhead.Option{bulkhead.WithName(c.stageName("bulkhead"))}, c.bulkhead.opts...)
	bs, err := bulkhead.New(c.bulkhead.limit, opts...)
	if err != nil {
		return nil, fmt.Errorf("retry.Bulkhead: %w", err)
	}
	return bs, nil
}

// errNeedIdempotent is the message of a Hedge without Idempotent.
var errNeedIdempotent = errors.New("retry.Hedge: the operation runs twice at once; declare that this is safe with retry.Idempotent()")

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

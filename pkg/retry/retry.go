// Package retry is the retry stage: it repeats an operation that failed with a retryable error, waiting per a
// backoff strategy, within a retry budget and the caller's deadline.
//
// The defaults are safe: three attempts, exponential backoff from 100ms capped at 10s with full jitter, a
// budget that keeps retries to about 10% of requests (plus a burst of 10), and only errors that say they are
// retryable are retried (see package failure). A retry stage that runs inside another one makes a single
// attempt, because retrying at every layer multiplies load.
package retry

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
)

const (
	defaultMaxAttempts = 3
	hardMaxAttempts    = 10
	defaultMaxHinted   = 30 * time.Second
)

// ErrInvalid is wrapped by every configuration error from this package.
var ErrInvalid = errors.New("retry: invalid configuration")

// Nested selects what a retry stage does when it runs inside another multiplying stage.
type Nested uint8

// Nesting modes.
const (
	Once  Nested = iota // make one attempt and emit NestedSkipped (the default)
	Allow               // retry anyway; the worst cases multiply
)

// Stage is the retry stage. It is immutable and safe for concurrent use; its budget is shared by every call.
type Stage struct {
	name        string
	maxAttempts int
	backoff     backoff.Backoff
	classifier  failure.Classifier
	budget      budget.Budget
	maxElapsed  time.Duration
	maxHinted   time.Duration
	nested      Nested
}

// Option configures a Stage.
type Option func(*Stage)

// WithName names the stage in events. The default is "retry".
func WithName(name string) Option { return func(s *Stage) { s.name = name } }

// WithMaxAttempts sets the total number of calls including the first, from 1 to 10. The default is 3.
func WithMaxAttempts(n int) Option { return func(s *Stage) { s.maxAttempts = n } }

// WithBackoff sets the delay strategy. The default is Exponential(100ms, 2).Cap(10s).FullJitter().
func WithBackoff(b backoff.Backoff) Option { return func(s *Stage) { s.backoff = b } }

// WithClassifier sets how errors are classified. The default is failure.Default.
func WithClassifier(c failure.Classifier) Option { return func(s *Stage) { s.classifier = c } }

// WithBudget sets the retry budget. The default is a private budget.Ratio(0.1, 10); budget.Unlimited removes
// the limit.
func WithBudget(b budget.Budget) Option { return func(s *Stage) { s.budget = b } }

// WithMaxElapsed stops retrying once this much time has passed since the first attempt, counting the wait
// that would come next. Zero, the default, means no limit.
func WithMaxElapsed(d time.Duration) Option { return func(s *Stage) { s.maxElapsed = d } }

// WithMaxHinted sets the longest server-provided delay (failure.Advice.After) the stage will wait out; a
// longer one stops the retry instead of being clamped. The default is 30s.
func WithMaxHinted(d time.Duration) Option { return func(s *Stage) { s.maxHinted = d } }

// WithNested sets the nesting mode. The default is Once.
func WithNested(n Nested) Option { return func(s *Stage) { s.nested = n } }

// New builds a retry stage. It returns an error for invalid configuration and never clamps silently.
func New(opts ...Option) (*Stage, error) {
	s := &Stage{
		name:        "retry",
		maxAttempts: defaultMaxAttempts,
		backoff:     backoff.Exponential(100*time.Millisecond, 2).Cap(10 * time.Second).FullJitter(),
		classifier:  failure.Default,
		maxHinted:   defaultMaxHinted,
	}
	for _, o := range opts {
		o(s)
	}
	if err := s.validate(); err != nil {
		return nil, err
	}
	if s.budget == nil {
		s.budget = budget.Must(budget.Ratio(0.1, 10))
	}
	return s, nil
}

// Must returns s, or panics if err is not nil. It is meant for package-level variables.
func Must(s *Stage, err error) *Stage {
	if err != nil {
		panic(err)
	}
	return s
}

func (s *Stage) validate() error {
	switch {
	case s.maxAttempts < 1 || s.maxAttempts > hardMaxAttempts:
		return fmt.Errorf("%w: max attempts must be in [1, %d], got %d", ErrInvalid, hardMaxAttempts, s.maxAttempts)
	case s.maxElapsed < 0:
		return fmt.Errorf("%w: max elapsed must not be negative, got %v", ErrInvalid, s.maxElapsed)
	case s.maxHinted <= 0:
		return fmt.Errorf("%w: max hinted delay must be positive, got %v", ErrInvalid, s.maxHinted)
	case s.backoff == nil:
		return fmt.Errorf("%w: backoff is nil", ErrInvalid)
	case s.classifier == nil:
		return fmt.Errorf("%w: classifier is nil", ErrInvalid)
	case s.nested != Once && s.nested != Allow:
		return fmt.Errorf("%w: unknown nesting mode %d", ErrInvalid, s.nested)
	}
	if v, ok := s.backoff.(backoff.Validator); ok {
		if err := v.Validate(); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalid, err)
		}
	}
	return nil
}

// Describe implements resilience.Stage.
func (s *Stage) Describe() resilience.Description {
	var b strings.Builder
	fmt.Fprintf(&b, "up to %d attempts", s.maxAttempts)
	if s.maxAttempts > 1 {
		b.WriteString(", waits (best..worst)")
		for i, bounds := range backoff.Plan(s.backoff, s.maxAttempts-1) {
			fmt.Fprintf(&b, " %d:%v..%v", i+1, bounds[0], bounds[1])
		}
	}
	if s.maxElapsed > 0 {
		fmt.Fprintf(&b, ", max elapsed %v", s.maxElapsed)
	}
	if s.nested == Once {
		b.WriteString(", single attempt when nested")
	}
	return resilience.Description{
		Kind:       "retry",
		Multiplier: s.maxAttempts,
		Guarded:    s.nested == Once,
		Text:       b.String(),
	}
}

// Wrap implements resilience.Stage.
func (s *Stage) Wrap(next resilience.Op) resilience.Op {
	return func(ctx context.Context, a resilience.Attempt) error { return s.run(ctx, a, next) }
}

// run is one call through the stage. Nothing here allocates on the success path.
func (s *Stage) run(ctx context.Context, a resilience.Attempt, next resilience.Op) error {
	if a.Nested() && s.nested == Once {
		a.Emit(ctx, resilience.Event{Kind: resilience.NestedSkipped, Stage: s.name})
		return next(ctx, a)
	}
	s.budget.Request()
	c := call{s: s, start: time.Now()}
	defer c.stopTimer()
	a = a.Nest()
	for retry := 0; ; retry++ {
		if err := ctx.Err(); err != nil {
			return s.giveUp(ctx, a, &c, contextReason(err), context.Cause(ctx))
		}
		a.Retry, a.Number = retry, retry+1
		c.emit(ctx, a, resilience.AttemptStart, 0, nil)
		err := next(ctx, a)
		c.attempts++
		c.emit(ctx, a, resilience.AttemptEnd, 0, err)
		if err == nil {
			s.budget.Result(true)
			return nil
		}
		c.ex.record(err)
		a.Prev = err

		delay, reason := s.plan(ctx, &c, err, retry)
		if reason != nil {
			return s.giveUp(ctx, a, &c, reason, nil)
		}
		c.emit(ctx, a, resilience.RetryScheduled, delay, err)
		if !c.wait(ctx, delay) {
			return s.giveUp(ctx, a, &c, contextReason(ctx.Err()), context.Cause(ctx))
		}
		c.prevDelay = delay
	}
}

// plan decides whether another attempt follows err and after what delay. A non-nil reason means stop.
func (s *Stage) plan(ctx context.Context, c *call, err error, retry int) (time.Duration, error) {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return 0, contextReason(ctxErr)
	}
	adv := s.classifier(err)
	switch adv.Class {
	case failure.ClassTransient, failure.ClassThrottled:
		s.budget.Result(false)
	case failure.ClassPermanent:
		return 0, ErrPermanent
	case failure.ClassUnknown:
		return 0, ErrUnclassified
	default: // a Classifier returned a Class this version does not know
		return 0, ErrUnclassified
	}
	if retry+1 >= s.maxAttempts {
		return 0, ErrMaxAttempts
	}
	elapsed := time.Since(c.start)
	if s.maxElapsed > 0 && elapsed >= s.maxElapsed {
		return 0, ErrMaxElapsed
	}
	delay, reason := s.delay(adv, retry, c.prevDelay)
	if reason != nil {
		return 0, reason
	}
	if s.maxElapsed > 0 && elapsed+delay > s.maxElapsed {
		return 0, ErrMaxElapsed
	}
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= delay {
		return 0, ErrDeadline
	}
	if !s.budget.AllowRetry() {
		return 0, ErrBudgetDenied
	}
	return delay, nil
}

// delay combines the backoff with the server's advice: at least After, or exactly After for Exact. After
// above maxHinted stops the retry.
func (s *Stage) delay(adv failure.Advice, retry int, prev time.Duration) (time.Duration, error) {
	d := max(s.backoff.Delay(retry, prev), 0)
	if adv.After <= 0 {
		return d, nil
	}
	if adv.After > s.maxHinted {
		return 0, ErrHintTooLong
	}
	if adv.Exact {
		return adv.After, nil
	}
	return max(d, adv.After), nil
}

func (s *Stage) giveUp(ctx context.Context, a resilience.Attempt, c *call, reason, cause error) error {
	c.ex.Reason = reason
	c.ex.Attempts = c.attempts
	c.ex.Elapsed = time.Since(c.start)
	c.ex.cause = cause
	e := c.ex // one allocation, on the failure path only
	if errors.Is(reason, ErrBudgetDenied) {
		c.emit(ctx, a, resilience.BudgetDenied, 0, &e)
	}
	c.emit(ctx, a, resilience.GaveUp, 0, &e)
	return &e
}

func contextReason(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return ErrDeadline
	}
	return ErrCanceled
}

// call is the per-call state; it lives on the caller's stack.
type call struct {
	s         *Stage
	start     time.Time
	attempts  int
	prevDelay time.Duration
	timer     *time.Timer
	ex        Exhausted
}

// emit reports an event with the time since the call began; unobserved, it does nothing, not even read the clock.
func (c *call) emit(ctx context.Context, a resilience.Attempt, kind resilience.EventKind, delay time.Duration, err error) {
	if !a.Observed() {
		return
	}
	a.Emit(ctx, resilience.Event{Kind: kind, Stage: c.s.name, Delay: delay, Err: err, Elapsed: time.Since(c.start)})
}

// wait sleeps for d on one timer per call (created at the first wait, reset afterwards). It reports false if
// ctx ended first.
func (c *call) wait(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	if c.timer == nil {
		c.timer = time.NewTimer(d)
	} else {
		c.timer.Reset(d)
	}
	select {
	case <-ctx.Done():
		return false
	case <-c.timer.C:
		return true
	}
}

func (c *call) stopTimer() {
	if c.timer != nil {
		c.timer.Stop()
	}
}

package retry

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/breaker"
	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
)

// nested selects what the retry stage does when it runs inside another multiplying stage.
type nested uint8

const (
	nestOnce  nested = iota // make one attempt and emit NestedSkipped (the default)
	nestAllow               // retry anyway; the worst cases multiply
)

// errInvalid is wrapped by every configuration error of the stage.
var errInvalid = errors.New("invalid configuration")

// stage is the retry stage. It is immutable and safe for concurrent use; its budget is shared by every call.
type stage struct {
	name        string
	maxAttempts int
	backoff     backoff.Backoff
	classifier  failure.Classifier
	budget      budget.Budget
	maxElapsed  time.Duration
	maxHinted   time.Duration
	nested      nested
}

// newStage builds the retry stage from c, whose zero fields mean the defaults.
func newStage(c *config) (*stage, error) {
	s := &stage{
		name:        c.name,
		maxAttempts: c.attempts,
		backoff:     c.backoff,
		classifier:  c.classifier,
		budget:      c.budget,
		maxElapsed:  c.maxElapsed,
		maxHinted:   c.maxHinted,
		nested:      c.nested,
	}
	if s.name == "" {
		s.name = "retry"
	}
	if s.maxAttempts == 0 {
		s.maxAttempts = defaultMaxAttempts
	}
	if s.backoff == nil {
		s.backoff = defaultBackoff()
	}
	if s.classifier == nil {
		s.classifier = classify
	}
	if s.maxHinted == 0 {
		s.maxHinted = defaultMaxHinted
	}
	if err := s.validate(); err != nil {
		return nil, err
	}
	if s.budget == nil {
		s.budget = defaultBudget()
	}
	return s, nil
}

func defaultBackoff() backoff.Backoff {
	return backoff.Exponential(defaultBackoffBase, 2).Cap(defaultBackoffMax).FullJitter()
}

func defaultBudget() budget.Budget {
	b, err := budget.Ratio(defaultBudgetRatio, defaultBudgetBurst)
	if err != nil {
		panic(err) // the constants are valid
	}
	return b
}

func (s *stage) validate() error {
	switch {
	case s.maxAttempts < 1 || s.maxAttempts > hardMaxAttempts:
		return fmt.Errorf("%w: max attempts must be in [1, %d], got %d", errInvalid, hardMaxAttempts, s.maxAttempts)
	case s.maxElapsed < 0:
		return fmt.Errorf("%w: max elapsed must not be negative, got %v", errInvalid, s.maxElapsed)
	case s.maxHinted <= 0:
		return fmt.Errorf("%w: max hinted delay must be positive, got %v", errInvalid, s.maxHinted)
	case s.backoff == nil:
		return fmt.Errorf("%w: backoff is nil", errInvalid)
	case s.classifier == nil:
		return fmt.Errorf("%w: classifier is nil", errInvalid)
	case s.nested != nestOnce && s.nested != nestAllow:
		return fmt.Errorf("%w: unknown nesting mode %d", errInvalid, s.nested)
	}
	if v, ok := s.backoff.(backoff.Validator); ok {
		if err := v.Validate(); err != nil {
			return fmt.Errorf("%w: %w", errInvalid, err)
		}
	}
	return nil
}

// Describe implements resilience.Stage.
func (s *stage) Describe() resilience.Description {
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
	if s.nested == nestOnce {
		b.WriteString(", single attempt when nested")
	}
	return resilience.Description{
		Kind:       "retry",
		Multiplier: s.maxAttempts,
		Guarded:    s.nested == nestOnce,
		Text:       b.String(),
	}
}

// Wrap implements resilience.Stage.
func (s *stage) Wrap(next resilience.Op) resilience.Op {
	return func(ctx context.Context, a resilience.Attempt) error { return s.run(ctx, a, next) }
}

// run is one call through the stage. Nothing here allocates on the success path.
func (s *stage) run(ctx context.Context, a resilience.Attempt, next resilience.Op) error {
	if a.Nested() && s.nested == nestOnce {
		a.Emit(ctx, resilience.Event{Kind: resilience.NestedSkipped, Stage: s.name})
		return next(ctx, a)
	}
	s.budget.Request()
	c := call{s: s, start: a.Began()}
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
		if retry == 0 && err == breaker.ErrOpen { //nolint:errorlint,err113 // the sentinel itself, not a wrapped one
			// The breaker rejected the first attempt, so the operation never ran: there is no history to
			// keep, and the caller gets the sentinel itself, which costs no allocation.
			c.emit(ctx, a, resilience.GaveUp, 0, err)
			return err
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
func (s *stage) plan(ctx context.Context, c *call, err error, retry int) (time.Duration, error) {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return 0, contextReason(ctxErr)
	}
	adv := s.classifier(err)
	switch adv.Class {
	case failure.ClassTransient, failure.ClassThrottled:
		s.budget.Result(false)
	case failure.ClassPermanent:
		return 0, errPermanent
	case failure.ClassUnknown:
		return 0, errUnclassified
	default: // a Classifier returned a Class this version does not know
		return 0, errUnclassified
	}
	if retry+1 >= s.maxAttempts {
		return 0, errMaxAttempts
	}
	elapsed := c.since()
	if s.maxElapsed > 0 && elapsed >= s.maxElapsed {
		return 0, errMaxElapsed
	}
	delay, reason := s.delay(adv, retry, c.prevDelay)
	if reason != nil {
		return 0, reason
	}
	if s.maxElapsed > 0 && elapsed+delay > s.maxElapsed {
		return 0, errMaxElapsed
	}
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= delay {
		return 0, errDeadline
	}
	if !s.budget.AllowRetry() {
		return 0, ErrBudget
	}
	return delay, nil
}

// delay combines the backoff with the server's advice: at least After, or exactly After for Exact. After
// above maxHinted stops the retry.
func (s *stage) delay(adv failure.Advice, retry int, prev time.Duration) (time.Duration, error) {
	d := max(s.backoff.Delay(retry, prev), 0)
	if adv.After <= 0 {
		return d, nil
	}
	if adv.After > s.maxHinted {
		return 0, errHintTooLong
	}
	if adv.Exact {
		return adv.After, nil
	}
	return max(d, adv.After), nil
}

func (s *stage) giveUp(ctx context.Context, a resilience.Attempt, c *call, reason, cause error) error {
	c.ex.reason = reason
	c.ex.attempts = c.attempts
	c.ex.elapsed = c.since()
	c.ex.cause = cause
	e := c.ex // one allocation, on the failure path only
	if errors.Is(reason, ErrBudget) {
		c.emit(ctx, a, resilience.BudgetDenied, 0, &e)
	}
	c.emit(ctx, a, resilience.GaveUp, 0, &e)
	return &e
}

func contextReason(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errDeadline
	}
	return errCanceled
}

// call is the per-call state; it lives on the caller's stack.
type call struct {
	s         *stage
	start     time.Duration // resilience.Mono at the start of the call
	attempts  int
	prevDelay time.Duration
	timer     *time.Timer
	ex        Exhausted
}

// since is the time elapsed since the call began.
func (c *call) since() time.Duration { return resilience.Mono() - c.start }

// emit reports an event with the time since the call began; unobserved, it does nothing, not even read the clock.
func (c *call) emit(ctx context.Context, a resilience.Attempt, kind resilience.EventKind, delay time.Duration, err error) {
	if !a.Observed() {
		return
	}
	a.Emit(ctx, resilience.Event{Kind: kind, Stage: c.s.name, Delay: delay, Err: err, Elapsed: c.since()})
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

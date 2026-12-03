// Package hedge is the hedging stage: if an attempt has not answered within a delay, it starts another
// attempt in parallel and takes whichever succeeds first, which cuts tail latency at the price of extra load.
//
// That price is why the stage is strict. It requires a budget.Budget, so hedges cannot multiply load without
// bound, and an Idempotent declaration, because a hedged operation runs twice. At most three attempts run for
// one call. A hedge is launched after the delay (Fixed, or Quantile learned from observed latencies) with no
// answer, or at once after an attempt fails with an error the classifier calls transient; each launch asks
// the budget first. The first success wins and the other attempts are canceled with the cause ErrLost. A
// failure that is not transient ends the call and cancels the rest with that error as the cause. Throttled
// counts as ending the call: hedging into an overloaded server makes it worse, and the retry stage outside
// honors the server's advice.
//
// The call returns only after every attempt has returned, so no goroutine outlives it. A panic in an attempt
// cancels the others and is raised again on the caller's goroutine. The context of every attempt, the winner's
// included, is canceled when the call returns, so read a response body inside the operation, not after.
//
// A hedge is not launched when the caller's deadline would pass before the delay does. The stage marks its
// attempts nested (resilience.Attempt.Nest) and sets Attempt.Hedged on every attempt after the first.
//
// gRPC treats hedging as an alternative to retry, and resilience.New enforces the product of the worst cases:
// a hedge of 3 inside a retry of 3 is 9 attempts per call and is refused unless resilience.AllowStacking is set.
package hedge

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
)

const (
	defaultMaxAttempts = 2
	minMaxAttempts     = 2
	maxAttemptsCap     = 3 // the hard cap
)

// ErrInvalid is wrapped by every configuration error from this package.
var ErrInvalid = errors.New("hedge: invalid configuration")

// ErrLost is the cancellation cause of an attempt that lost the race to another.
var ErrLost = errors.New("hedge: another attempt finished first")

// errPanicked is the cancellation cause of the attempts left running when one panics.
var errPanicked = errors.New("hedge: an attempt panicked")

// Stage is the hedging stage. It is immutable and safe for concurrent use; its budget (and a learned delay)
// is shared by every call.
type Stage struct {
	name       string
	after      Delay
	max        int
	budget     budget.Budget
	idempotent bool
	classifier failure.Classifier
}

// Option configures a Stage.
type Option func(*Stage)

// WithName names the stage in events. The default is "hedge".
func WithName(name string) Option { return func(s *Stage) { s.name = name } }

// WithMaxAttempts sets the most attempts running for one call, including the first, from 2 to 3. The default
// is 2.
func WithMaxAttempts(n int) Option { return func(s *Stage) { s.max = n } }

// WithBudget sets the budget every launched hedge draws from. It is required: no budget, no hedging. Sharing
// the retry stage's budget keeps the extra load of both together under one bound.
func WithBudget(b budget.Budget) Option { return func(s *Stage) { s.budget = b } }

// Idempotent declares that running the operation more than once, at the same time, is safe. It is required.
func Idempotent() Option { return func(s *Stage) { s.idempotent = true } }

// WithClassifier sets how a failed attempt is judged: transient errors launch the next attempt at once, any
// other class ends the call. The default is failure.Default.
func WithClassifier(c failure.Classifier) Option { return func(s *Stage) { s.classifier = c } }

// New builds a hedging stage that launches another attempt when one has not answered after the delay. It
// returns an error for invalid configuration, including a missing budget or Idempotent declaration.
func New(after Delay, opts ...Option) (*Stage, error) {
	s := &Stage{name: "hedge", after: after, max: defaultMaxAttempts, classifier: failure.Default}
	for _, o := range opts {
		o(s)
	}
	if err := s.validate(); err != nil {
		return nil, err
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
	case s.after == nil:
		return fmt.Errorf("%w: delay is nil", ErrInvalid)
	case s.budget == nil:
		return fmt.Errorf("%w: a budget is required: no budget, no hedging", ErrInvalid)
	case !s.idempotent:
		return fmt.Errorf("%w: the operation must be declared safe to run twice: pass Idempotent()", ErrInvalid)
	case s.max < minMaxAttempts || s.max > maxAttemptsCap:
		return fmt.Errorf("%w: max attempts must be in [%d, %d], got %d", ErrInvalid, minMaxAttempts, maxAttemptsCap, s.max)
	case s.classifier == nil:
		return fmt.Errorf("%w: classifier is nil", ErrInvalid)
	}
	if v, ok := s.after.(interface{ Validate() error }); ok {
		if err := v.Validate(); err != nil {
			return fmt.Errorf("%w: %w", ErrInvalid, err)
		}
	}
	return nil
}

// Describe implements resilience.Stage.
func (s *Stage) Describe() resilience.Description {
	when := fmt.Sprint(s.after)
	if d, ok := s.after.(fmt.Stringer); ok {
		when = d.String()
	}
	return resilience.Description{
		Kind:       "hedge",
		Multiplier: s.max,
		Text:       fmt.Sprintf("up to %d parallel attempts, a hedge %s, budget-gated, losers canceled", s.max, when),
	}
}

// Wrap implements resilience.Stage.
func (s *Stage) Wrap(next resilience.Op) resilience.Op {
	return func(ctx context.Context, a resilience.Attempt) error { return s.run(ctx, a, next) }
}

func (s *Stage) run(ctx context.Context, a resilience.Attempt, next resilience.Op) error {
	if ctx.Err() != nil {
		return context.Cause(ctx) //nolint:wrapcheck // the cause is the caller's own error, returned unchanged
	}
	s.budget.Request()
	c := &call{
		s: s, ctx: ctx, a: a, next: next,
		start:   time.Now(),
		sc:      sched{max: s.max},
		results: make(chan result, s.max),
		delay:   s.after.Next(),
	}
	return c.exec()
}

// result is what one attempt reports.
type result struct {
	idx      int
	hedged   bool
	err      error
	panicked bool
	pval     any
}

// call is the state of one call through the stage. The coordinator (the caller's goroutine) is the only one that
// touches it; attempts communicate through results.
type call struct {
	s     *Stage
	ctx   context.Context
	a     resilience.Attempt
	next  resilience.Op
	start time.Time
	delay time.Duration

	sc      sched
	results chan result
	cancels [maxAttemptsCap]context.CancelCauseFunc
	wg      sync.WaitGroup
	timer   *time.Timer
	tc      <-chan time.Time // the timer's channel while a hedge is pending, else nil

	won      bool // an attempt succeeded
	fatalErr error
	lastErr  error // the latest transient failure
	panicked bool
	pval     any
}

func (c *call) exec() error {
	defer c.cleanup()
	c.launch(nil)
	c.arm()
	done := c.ctx.Done()
	for c.sc.inflight > 0 {
		select {
		case r := <-c.results:
			c.onResult(r)
		case <-c.tc:
			c.tc = nil
			if c.sc.step(evTimer) == actLaunch {
				c.tryLaunch(nil)
			}
		case <-done:
			done, c.tc = nil, nil
			c.sc.step(evStop)
		}
	}
	c.wg.Wait()
	return c.outcome()
}

// launch starts the next attempt in its own goroutine, with its own cancelable context.
func (c *call) launch(prev error) {
	idx := c.sc.launched
	c.sc.launch()
	hedged := idx > 0
	a := c.a.Nest()
	if hedged {
		a.Hedged, a.Number, a.Prev = true, c.a.Number+idx, prev
		c.emit(resilience.HedgeLaunched, nil)
	}
	ctx, cancel := context.WithCancelCause(c.ctx)
	c.cancels[idx] = cancel
	c.wg.Go(func() { c.attempt(ctx, idx, hedged, a) })
}

// attempt runs one attempt and reports it. A panic is recovered here, because WaitGroup.Go must not panic, and
// raised again by the coordinator.
func (c *call) attempt(ctx context.Context, idx int, hedged bool, a resilience.Attempt) {
	r := result{idx: idx, hedged: hedged}
	defer func() {
		if p := recover(); p != nil {
			r.panicked, r.pval = true, p
		}
		c.results <- r
	}()
	r.err = c.next(ctx, a)
}

// tryLaunch starts a hedge if the budget allows it. The wait for the one after starts from now.
func (c *call) tryLaunch(prev error) {
	if !c.s.budget.AllowRetry() {
		c.emit(resilience.BudgetDenied, nil)
		c.sc.step(evDenied)
		return
	}
	c.launch(prev)
	c.arm()
}

// arm schedules the next hedge, unless none may be launched or the deadline would pass first.
func (c *call) arm() {
	c.tc = nil
	if !c.sc.canLaunch() {
		return
	}
	if dl, ok := c.ctx.Deadline(); ok && time.Until(dl) <= c.delay {
		return
	}
	if c.timer == nil {
		c.timer = time.NewTimer(c.delay)
	} else {
		c.timer.Reset(c.delay)
	}
	c.tc = c.timer.C
}

func (c *call) onResult(r result) {
	if c.sc.decided {
		c.sc.step(evLoser) // a loser's outcome says nothing: it is not fed to the budget or the delay
		return
	}
	switch {
	case r.panicked:
		c.panicked, c.pval = true, r.pval
		c.sc.step(evFatal)
		c.cancelOthers(r.idx, errPanicked)
	case r.err == nil:
		c.won = true
		c.sc.step(evSuccess)
		c.cancelOthers(r.idx, ErrLost)
		c.s.budget.Result(true)
		c.s.after.Observe(time.Since(c.start))
		if r.hedged {
			c.emit(resilience.HedgeWon, nil)
		}
	default:
		c.onFailure(r)
	}
}

func (c *call) onFailure(r result) {
	adv := c.s.classifier(r.err)
	if adv.Class != failure.ClassTransient {
		c.fatalErr = r.err
		c.sc.step(evFatal)
		c.cancelOthers(r.idx, r.err)
		return
	}
	c.lastErr = r.err
	c.s.budget.Result(false)
	if c.sc.step(evTransient) == actLaunch {
		c.tryLaunch(r.err)
	}
}

func (c *call) cancelOthers(except int, cause error) {
	for i := range c.sc.launched {
		if i != except {
			c.cancels[i](cause)
		}
	}
}

// cleanup stops the timer and releases every attempt's context.
func (c *call) cleanup() {
	if c.timer != nil {
		c.timer.Stop()
	}
	for i := range c.sc.launched {
		c.cancels[i](nil)
	}
}

// outcome is the error of the call, once every attempt has returned.
func (c *call) outcome() error {
	if c.panicked {
		panic(c.pval)
	}
	if c.won {
		return nil
	}
	if err := c.ctx.Err(); err != nil && (c.fatalErr == nil || errors.Is(c.fatalErr, err)) {
		return context.Cause(c.ctx) //nolint:wrapcheck // the cause is the caller's own error, returned unchanged
	}
	if c.fatalErr != nil {
		return c.fatalErr
	}
	return c.lastErr
}

func (c *call) emit(kind resilience.EventKind, err error) {
	if c.a.Observed() {
		c.a.Emit(c.ctx, resilience.Event{Kind: kind, Stage: c.s.name, Err: err, Elapsed: time.Since(c.start)})
	}
}

// Package resilience is the pipeline model: independent stages (retry, circuit breaker, bulkhead, ...) wrap an
// operation like http.Handler middleware, outermost first. The result value of an operation never flows
// through the stages, so they are not generic; generics appear only at the call edge, in Pipeline.Do.
//
// # Writing a stage
//
// A Stage turns the next Op into a new Op. The contract is stable:
//
//   - Wrap is called once, at construction of the Pipeline, and the returned Op may be called concurrently.
//   - A stage is immutable after construction; state it owns (budget, breaker window) lives behind its own
//     synchronization.
//   - The Op passes the Attempt on by value. Change only the exported fields and use Attempt.Nest; never drop
//     the value, because it carries the observer and the caller's function.
//   - Report through Attempt.Emit, which costs a nil check when nobody is watching.
//   - A stage that can start more than one attempt reports Description.Multiplier > 1, marks the attempts it
//     starts with Attempt.Nest, and honors Attempt.Nested when it was asked to stay single-shot.
//   - A stage must not retain the context or the Attempt beyond the call.
package resilience

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Op is one unit of work. It receives the attempt's context and attempt metadata by value (no
// context.WithValue allocation per attempt).
type Op func(ctx context.Context, a Attempt) error

// Stage wraps next. Stages are immutable after construction and safe for concurrent use.
type Stage interface {
	Wrap(next Op) Op
	Describe() Description
}

// Description is what a stage says about itself, for validation and Explain.
type Description struct {
	// Kind is a short stable name such as "retry". The kind "timeout.attempt" marks a per-attempt timeout,
	// which New requires to sit inside (after) any stage that starts more than one attempt.
	Kind string
	// Multiplier is the worst-case number of calls the stage makes to next per call it receives; 0 and 1
	// both mean one.
	Multiplier int
	// Guarded is true when the stage makes a single attempt if it runs inside another multiplying stage
	// (the nesting guard), so it does not multiply there.
	Guarded bool
	// Text is a one-line human description including the stage's bounds.
	Text string
}

// Attempt is the metadata of one call, passed by value.
type Attempt struct {
	Number int   // 1-based, counting retries and hedges in order of launch
	Retry  int   // 0 for the first call
	Hedged bool  // true for a speculative parallel attempt
	Prev   error // error of the previous attempt, nil on the first

	nested bool
	began  time.Duration
	obs    *observerGuard
	call   caller
}

// caller runs the operation the user gave to Run, RunAttempt or Do. It is an interface, not a func field, so
// that Do[T] needs a single allocation and Run none.
type caller interface {
	call(ctx context.Context, a Attempt) error
}

// Began is the Mono reading taken when the call entered the pipeline. A stage that handles the first attempt
// may use it instead of reading the clock again: the stages above it take nanoseconds, not a wait.
func (a Attempt) Began() time.Duration { return a.began }

// Nested reports whether a stage that multiplies attempts is already running above this one.
func (a Attempt) Nested() bool { return a.nested }

// Nest returns a copy marked as running inside a multiplying stage. Stages that start attempts pass the
// result to next.
func (a Attempt) Nest() Attempt {
	a.nested = true
	return a
}

// Observed reports whether an observer is attached, so a stage can skip work (a clock read) that only an
// event needs.
func (a Attempt) Observed() bool { return a.obs != nil }

// Emit sends e, with e.Attempt set to a, to the pipeline's observer. Without an observer it only checks a
// nil pointer.
func (a Attempt) Emit(ctx context.Context, e Event) {
	if a.obs == nil {
		return
	}
	e.Attempt = a
	a.obs.emit(ctx, e)
}

func terminal(ctx context.Context, a Attempt) error { return a.call.call(ctx, a) }

type runCall func(context.Context) error

func (f runCall) call(ctx context.Context, _ Attempt) error { return f(ctx) }

type opCall Op

func (f opCall) call(ctx context.Context, a Attempt) error { return f(ctx, a) }

// doCall carries the typed result of Do[T] around the stages, which only see errors.
type doCall[T any] struct {
	fn  func(context.Context) (T, error)
	mu  sync.Mutex
	out T
	set bool
}

// call keeps the first successful result, so concurrent attempts (hedges) cannot overwrite the winner.
func (c *doCall[T]) call(ctx context.Context, _ Attempt) error {
	v, err := c.fn(ctx)
	if err != nil {
		return err
	}
	c.mu.Lock()
	if !c.set {
		c.out, c.set = v, true
	}
	c.mu.Unlock()
	return nil
}

// errInvalidPipeline is wrapped by every error New returns.
var errInvalidPipeline = errors.New("resilience: invalid pipeline")

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errInvalidPipeline, fmt.Sprintf(format, args...))
}

func explain(stages []Stage, maxAttempts int) string {
	var b strings.Builder
	for i, s := range stages {
		d := s.Describe()
		fmt.Fprintf(&b, "%d. %s: %s\n", i+1, d.Kind, d.Text)
	}
	fmt.Fprintf(&b, "worst case: %d attempts per call", maxAttempts)
	return b.String()
}

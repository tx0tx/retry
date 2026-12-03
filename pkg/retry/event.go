package retry

import (
	"context"
	"time"

	"github.com/tx0tx/retry/internal/breaker"
	"github.com/tx0tx/retry/internal/resilience"
)

// Event is something that happened to a call, passed to the functions given to OnRetry and Observe.
type Event struct {
	// Kind is one of "attempt_start", "attempt_end", "retry_scheduled", "gave_up", "budget_denied",
	// "breaker_transition", "hedge_launched", "hedge_won", "rejected" or "nested_skipped". New kinds may be
	// added; ignore the ones you do not know.
	Kind string
	// Stage is the name of the stage that reported it: the policy's Name, or name.breaker and so on.
	Stage string
	// Attempt is the 1-based number of the attempt the event belongs to.
	Attempt int
	// Hedged is true if that attempt is a speculative parallel one.
	Hedged bool
	// Delay is the wait before the next attempt, for "retry_scheduled".
	Delay time.Duration
	// Err is the error that caused the event, if any: the failed attempt, or the final error of "gave_up".
	Err error
	// Elapsed is the time since the call began.
	Elapsed time.Duration
	// From and To are the breaker states, "closed", "open" or "half-open", for "breaker_transition".
	From, To string
}

func newEvent(e resilience.Event) Event {
	ev := Event{
		Kind:    e.Kind.String(),
		Stage:   e.Stage,
		Attempt: e.Attempt.Number,
		Hedged:  e.Attempt.Hedged,
		Delay:   e.Delay,
		Err:     e.Err,
		Elapsed: e.Elapsed,
	}
	if e.Kind == resilience.BreakerTransition {
		ev.From, ev.To = breaker.State(e.From).String(), breaker.State(e.To).String()
	}
	return ev
}

type observerFunc func(ctx context.Context, e resilience.Event)

func (f observerFunc) Observe(ctx context.Context, e resilience.Event) { f(ctx, e) }

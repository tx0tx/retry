package resilience

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"
)

// EventKind says what an Event reports.
type EventKind uint8

// Event kinds. New kinds may be added at the end; observers should ignore kinds they do not know.
const (
	AttemptStart      EventKind = iota + 1 // an attempt is about to run
	AttemptEnd                             // an attempt returned; Err is its error, Elapsed its duration
	RetryScheduled                         // a retry will follow after Delay
	GaveUp                                 // no more attempts; Err is the final error
	BudgetDenied                           // a retry was wanted but the budget refused it
	BreakerTransition                      // a circuit breaker moved from state From to state To
	HedgeLaunched                          // a speculative parallel attempt started
	HedgeWon                               // a hedged attempt produced the result
	Rejected                               // a stage refused the call locally (open breaker, full bulkhead, throttle)
	NestedSkipped                          // the nesting guard let a retry stage make a single attempt
)

var eventKindNames = [...]string{
	AttemptStart:      "attempt_start",
	AttemptEnd:        "attempt_end",
	RetryScheduled:    "retry_scheduled",
	GaveUp:            "gave_up",
	BudgetDenied:      "budget_denied",
	BreakerTransition: "breaker_transition",
	HedgeLaunched:     "hedge_launched",
	HedgeWon:          "hedge_won",
	Rejected:          "rejected",
	NestedSkipped:     "nested_skipped",
}

func (k EventKind) String() string {
	if int(k) < len(eventKindNames) && eventKindNames[k] != "" {
		return eventKindNames[k]
	}
	return "unknown"
}

// Event is passed by value; emitting one allocates nothing.
type Event struct {
	Kind     EventKind
	Stage    string // instance name set at construction
	Attempt  Attempt
	Delay    time.Duration
	Err      error
	From, To uint8 // breaker states
	Elapsed  time.Duration
}

// Observer receives events. It must not block and must not panic; the pipeline recovers a panic, reports it
// once through slog.Default at error level, and carries on, so telemetry cannot break a call.
type Observer interface {
	Observe(ctx context.Context, e Event)
}

type multi []Observer

func (m multi) Observe(ctx context.Context, e Event) {
	for _, o := range m {
		o.Observe(ctx, e)
	}
}

// Multi fans events out to every non-nil observer, in order.
func Multi(observers ...Observer) Observer {
	var m multi
	for _, o := range observers {
		if o != nil {
			m = append(m, o)
		}
	}
	if len(m) == 1 {
		return m[0]
	}
	return m
}

type observerGuard struct {
	o        Observer
	reported atomic.Bool
}

func (g *observerGuard) emit(ctx context.Context, e Event) {
	defer func() {
		if r := recover(); r != nil && g.reported.CompareAndSwap(false, true) {
			slog.Default().ErrorContext(ctx, "resilience: observer panicked; further panics are not reported",
				"panic", r, "event", e.Kind.String(), "stage", e.Stage)
		}
	}()
	g.o.Observe(ctx, e)
}

// Package otelretry reports resilience events to OpenTelemetry: counters and a histogram through the metrics
// API, and span events on the span that is active in the call's context.
//
// The core library never imports OpenTelemetry; this Observer gets the call's context with every event, so
// the events land on the caller's span without any change to the call path.
//
// Metrics, all with the attribute retry.stage (the stage's name):
//
//	retry.attempts          counter    attempts that ended; also retry.outcome = success | error
//	retry.retries           counter    retries scheduled
//	retry.gave_up           counter    calls that ended without success
//	retry.budget_denied     counter    retries the budget refused
//	retry.rejected          counter    calls refused locally (open breaker, full bulkhead, throttle)
//	retry.hedges            counter    speculative attempts launched
//	retry.hedge_wins        counter    calls won by a hedged attempt
//	retry.breaker.state     gauge      the state a circuit breaker last moved to
//	retry.attempt.elapsed   histogram  seconds since the call began, at the end of each attempt
//
// Span events carry the event kind as the name (retry_scheduled, gave_up, ...) and the attributes
// retry.stage, retry.attempt, retry.delay (seconds) and retry.error. Attempt starts and successful attempts
// add nothing to the span.
//
// The retry. attribute names are this library's own; no OpenTelemetry semantic convention covers a
// resilience stage, and the HTTP resend count (http.request.resend_count) belongs on the HTTP client span,
// which is the instrumentation's to set.
package retryotel

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/tx0tx/retry/internal/resilience"
)

const instrumentation = "github.com/tx0tx/retry/pkg/retryotel"

// Attribute keys.
const (
	AttrStage   = attribute.Key("retry.stage")
	AttrOutcome = attribute.Key("retry.outcome")
	AttrAttempt = attribute.Key("retry.attempt")
	AttrDelay   = attribute.Key("retry.delay")
	AttrError   = attribute.Key("retry.error")
)

type config struct {
	meters metric.MeterProvider
}

// Option configures an Observer.
type Option func(*config)

// WithMeterProvider sets the provider the instruments come from. The default is the global provider.
func WithMeterProvider(mp metric.MeterProvider) Option { return func(c *config) { c.meters = mp } }

// Observer is a resilience.Observer that reports to OpenTelemetry. It is safe for concurrent use.
type Observer struct {
	attempts, retries, gaveUp, budgetDenied, rejected, hedges, hedgeWins metric.Int64Counter
	breakerState                                                         metric.Int64Gauge
	elapsed                                                              metric.Float64Histogram
}

var _ resilience.Observer = (*Observer)(nil)

// New creates the instruments and returns an Observer.
func New(opts ...Option) (*Observer, error) {
	cfg := config{meters: otel.GetMeterProvider()}
	for _, o := range opts {
		o(&cfg)
	}
	m := cfg.meters.Meter(instrumentation)
	var (
		o   Observer
		err error
	)
	counter := func(dst *metric.Int64Counter, name, unit, desc string) {
		if err != nil {
			return
		}
		*dst, err = m.Int64Counter(name, metric.WithUnit(unit), metric.WithDescription(desc))
	}
	counter(&o.attempts, "retry.attempts", "{attempt}", "Attempts that ended.")
	counter(&o.retries, "retry.retries", "{retry}", "Retries scheduled.")
	counter(&o.gaveUp, "retry.gave_up", "{call}", "Calls that ended without success.")
	counter(&o.budgetDenied, "retry.budget_denied", "{retry}", "Retries the retry budget refused.")
	counter(&o.rejected, "retry.rejected", "{call}", "Calls refused locally by a breaker, bulkhead or throttle.")
	counter(&o.hedges, "retry.hedges", "{attempt}", "Speculative attempts launched.")
	counter(&o.hedgeWins, "retry.hedge_wins", "{call}", "Calls won by a hedged attempt.")
	if err == nil {
		o.breakerState, err = m.Int64Gauge("retry.breaker.state",
			metric.WithDescription("The state a circuit breaker last moved to."))
	}
	if err == nil {
		o.elapsed, err = m.Float64Histogram("retry.attempt.elapsed", metric.WithUnit("s"),
			metric.WithDescription("Seconds since the call began, at the end of each attempt."))
	}
	if err != nil {
		return nil, fmt.Errorf("otelretry: create instruments: %w", err)
	}
	return &o, nil
}

// Observe implements resilience.Observer.
func (o *Observer) Observe(ctx context.Context, e resilience.Event) {
	stage := AttrStage.String(e.Stage)
	switch e.Kind {
	case resilience.AttemptEnd:
		outcome := "success"
		if e.Err != nil {
			outcome = "error"
		}
		set := metric.WithAttributes(stage, AttrOutcome.String(outcome))
		o.attempts.Add(ctx, 1, set)
		o.elapsed.Record(ctx, e.Elapsed.Seconds(), set)
	case resilience.RetryScheduled:
		o.retries.Add(ctx, 1, metric.WithAttributes(stage))
	case resilience.GaveUp:
		o.gaveUp.Add(ctx, 1, metric.WithAttributes(stage))
	case resilience.BudgetDenied:
		o.budgetDenied.Add(ctx, 1, metric.WithAttributes(stage))
	case resilience.Rejected:
		o.rejected.Add(ctx, 1, metric.WithAttributes(stage))
	case resilience.HedgeLaunched:
		o.hedges.Add(ctx, 1, metric.WithAttributes(stage))
	case resilience.HedgeWon:
		o.hedgeWins.Add(ctx, 1, metric.WithAttributes(stage))
	case resilience.BreakerTransition:
		o.breakerState.Record(ctx, int64(e.To), metric.WithAttributes(stage))
	case resilience.AttemptStart, resilience.NestedSkipped:
	}
	addSpanEvent(ctx, e, stage)
}

func addSpanEvent(ctx context.Context, e resilience.Event, stage attribute.KeyValue) {
	span := trace.SpanFromContext(ctx)
	if !span.IsRecording() {
		return
	}
	if e.Kind == resilience.AttemptStart || (e.Kind == resilience.AttemptEnd && e.Err == nil) {
		return
	}
	attrs := make([]attribute.KeyValue, 0, 4)
	attrs = append(attrs, stage, AttrAttempt.Int(e.Attempt.Number))
	if e.Delay > 0 {
		attrs = append(attrs, AttrDelay.Float64(e.Delay.Seconds()))
	}
	if e.Err != nil {
		attrs = append(attrs, AttrError.String(e.Err.Error()))
	}
	span.AddEvent(e.Kind.String(), trace.WithAttributes(attrs...))
}

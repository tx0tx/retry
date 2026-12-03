// Package slogretry logs resilience events with log/slog. A call that succeeds on its first attempt logs
// nothing.
package slogobs

import (
	"context"
	"log/slog"

	"github.com/tx0tx/retry/internal/resilience"
)

// Observer is a resilience.Observer that writes to a slog.Logger. It checks Enabled before building
// attributes and uses LogAttrs, so a disabled level costs one check.
type Observer struct {
	logger *slog.Logger
}

// New returns an Observer writing to logger, or to slog.Default() when logger is nil.
func New(logger *slog.Logger) *Observer {
	if logger == nil {
		logger = slog.Default()
	}
	return &Observer{logger: logger}
}

// Observe implements resilience.Observer. Retries and rejections log at Warn, giving up at Error, an attempt
// that failed and the nesting guard at Debug; attempt starts and successful attempts are not logged.
func (o *Observer) Observe(ctx context.Context, e resilience.Event) {
	level, msg, ok := classify(e)
	if !ok || !o.logger.Enabled(ctx, level) {
		return
	}
	attrs := make([]slog.Attr, 0, 8)
	attrs = append(attrs,
		slog.String("retry.stage", e.Stage),
		slog.Int("retry.attempt", e.Attempt.Number),
	)
	if e.Delay > 0 {
		attrs = append(attrs, slog.Duration("retry.delay", e.Delay))
	}
	if e.Elapsed > 0 {
		attrs = append(attrs, slog.Duration("retry.elapsed", e.Elapsed))
	}
	if e.Kind == resilience.BreakerTransition {
		attrs = append(attrs, slog.Int("retry.from", int(e.From)), slog.Int("retry.to", int(e.To)))
	}
	if e.Err != nil {
		attrs = append(attrs, slog.Any("error", e.Err))
	}
	o.logger.LogAttrs(ctx, level, msg, attrs...)
}

func classify(e resilience.Event) (slog.Level, string, bool) {
	switch e.Kind {
	case resilience.AttemptEnd:
		return slog.LevelDebug, "attempt failed", e.Err != nil
	case resilience.RetryScheduled:
		return slog.LevelWarn, "retrying", true
	case resilience.GaveUp:
		return slog.LevelError, "giving up", true
	case resilience.BudgetDenied:
		return slog.LevelWarn, "retry budget denied the retry", true
	case resilience.BreakerTransition:
		return slog.LevelWarn, "circuit breaker changed state", true
	case resilience.HedgeLaunched:
		return slog.LevelDebug, "hedge launched", true
	case resilience.HedgeWon:
		return slog.LevelDebug, "hedge won", true
	case resilience.Rejected:
		return slog.LevelWarn, "call rejected", true
	case resilience.NestedSkipped:
		return slog.LevelDebug, "nested retry stage made a single attempt", true
	case resilience.AttemptStart:
	}
	return slog.LevelDebug, "", false
}

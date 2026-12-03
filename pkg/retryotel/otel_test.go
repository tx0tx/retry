package retryotel_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/failure"
	otelretry "github.com/tx0tx/retry/pkg/retryotel"
	"github.com/tx0tx/retry/internal/resilience"
	"github.com/tx0tx/retry/pkg/retry"
)

var errBoom = failure.Transient(errors.New("boom"))

type harness struct {
	reader *sdkmetric.ManualReader
	obs    *otelretry.Observer
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	obs, err := otelretry.New(otelretry.WithMeterProvider(mp))
	if err != nil {
		t.Fatal(err)
	}
	return &harness{reader: reader, obs: obs}
}

func (h *harness) pipeline(t *testing.T, opts ...retry.Option) *resilience.Pipeline {
	t.Helper()
	opts = append([]retry.Option{
		retry.WithName("db"),
		retry.WithBackoff(backoff.Constant(100 * time.Millisecond)),
		retry.WithBudget(budget.Unlimited()),
	}, opts...)
	p, err := resilience.NewWith([]resilience.Option{resilience.WithObserver(h.obs)}, retry.Must(retry.New(opts...)))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// collect returns the metrics by name.
func (h *harness) collect(t *testing.T) map[string]metricdata.Metrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := h.reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	out := map[string]metricdata.Metrics{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			out[m.Name] = m
		}
	}
	return out
}

// sum returns the counter value for the data point carrying every given attribute.
func sum(t *testing.T, m metricdata.Metrics, want ...attribute.KeyValue) int64 {
	t.Helper()
	if m.Data == nil {
		return 0 // an instrument that never recorded reports nothing
	}
	data, ok := m.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("%s is %T, want Sum[int64]", m.Name, m.Data)
	}
	for _, dp := range data.DataPoints {
		match := true
		for _, kv := range want {
			if v, found := dp.Attributes.Value(kv.Key); !found || v != kv.Value {
				match = false
			}
		}
		if match {
			return dp.Value
		}
	}
	return 0
}

func TestRetriedCallCountsAttemptsRetriesAndOutcomes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		calls := 0
		err := h.pipeline(t).Run(t.Context(), func(context.Context) error {
			calls++
			if calls < 3 {
				return errBoom
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		m := h.collect(t)
		stage := otelretry.AttrStage.String("db")
		if got := sum(t, m["retry.attempts"], stage, otelretry.AttrOutcome.String("error")); got != 2 {
			t.Errorf("failed attempts = %d, want 2", got)
		}
		if got := sum(t, m["retry.attempts"], stage, otelretry.AttrOutcome.String("success")); got != 1 {
			t.Errorf("successful attempts = %d, want 1", got)
		}
		if got := sum(t, m["retry.retries"], stage); got != 2 {
			t.Errorf("retries = %d, want 2", got)
		}
		if got := sum(t, m["retry.gave_up"], stage); got != 0 {
			t.Errorf("gave_up = %d, want 0 for a call that succeeded", got)
		}
	})
}

func TestElapsedHistogramRecordsVirtualTimeAtEachAttemptEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		calls := 0
		_ = h.pipeline(t).Run(t.Context(), func(context.Context) error {
			calls++
			if calls < 3 {
				return errBoom
			}
			return nil
		})
		hist, ok := h.collect(t)["retry.attempt.elapsed"].Data.(metricdata.Histogram[float64])
		if !ok || len(hist.DataPoints) == 0 {
			t.Fatalf("no histogram data: %+v", h.collect(t)["retry.attempt.elapsed"])
		}
		var count uint64
		var total float64
		for _, dp := range hist.DataPoints {
			count += dp.Count
			total += dp.Sum
		}
		// Attempts end at 0s, 0.1s and 0.2s into the call.
		if count != 3 || total < 0.29 || total > 0.31 {
			t.Errorf("count=%d sum=%v, want 3 attempts summing to 0.3s", count, total)
		}
	})
}

func TestGivingUpAndBudgetDenialAreCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		denied := budget.Must(budget.Ratio(0.1, 1)) // one token of burst, spent by the first retry
		p := h.pipeline(t, retry.WithBudget(denied), retry.WithMaxAttempts(5))
		err := p.Run(t.Context(), func(context.Context) error { return errBoom })
		if !errors.Is(err, retry.ErrBudgetDenied) {
			t.Fatalf("err = %v, want the budget to run out", err)
		}
		m := h.collect(t)
		stage := otelretry.AttrStage.String("db")
		if sum(t, m["retry.gave_up"], stage) != 1 || sum(t, m["retry.budget_denied"], stage) != 1 {
			t.Errorf("gave_up=%d budget_denied=%d, want 1 and 1", sum(t, m["retry.gave_up"], stage), sum(t, m["retry.budget_denied"], stage))
		}
	})
}

func TestSpanEventsLandOnTheActiveSpan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		rec := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
		ctx, span := tp.Tracer("test").Start(t.Context(), "call")

		calls := 0
		_ = h.pipeline(t).Run(ctx, func(context.Context) error {
			calls++
			if calls < 2 {
				return errBoom
			}
			return nil
		})
		span.End()

		ended := rec.Ended()
		if len(ended) != 1 {
			t.Fatalf("ended spans = %d, want 1", len(ended))
		}
		names := make([]string, 0, len(ended[0].Events()))
		for _, ev := range ended[0].Events() {
			names = append(names, ev.Name)
		}
		want := []string{"attempt_end", "retry_scheduled"}
		if len(names) != len(want) || names[0] != want[0] || names[1] != want[1] {
			t.Fatalf("span events = %v, want %v (no event for starts or the successful attempt)", names, want)
		}
		sched := ended[0].Events()[1]
		attrs := attribute.NewSet(sched.Attributes...)
		if d, _ := attrs.Value(otelretry.AttrDelay); d.AsFloat64() != 0.1 {
			t.Errorf("retry.delay = %v, want 0.1 seconds", d.AsFloat64())
		}
		if s, _ := attrs.Value(otelretry.AttrStage); s.AsString() != "db" {
			t.Errorf("retry.stage = %q, want db", s.AsString())
		}
	})
}

func TestNoActiveSpanIsFine(t *testing.T) {
	h := newHarness(t)
	h.obs.Observe(t.Context(), resilience.Event{Kind: resilience.GaveUp, Stage: "x", Err: errBoom})
}

func TestEveryEventKindIsAccepted(t *testing.T) {
	h := newHarness(t)
	for k := resilience.AttemptStart; k <= resilience.NestedSkipped+1; k++ {
		h.obs.Observe(t.Context(), resilience.Event{Kind: k, Stage: "x", Err: errBoom, To: 2})
	}
	m := h.collect(t)
	if got := sum(t, m["retry.rejected"]); got != 1 {
		t.Errorf("rejected = %d, want 1", got)
	}
	g, ok := m["retry.breaker.state"].Data.(metricdata.Gauge[int64])
	if !ok || len(g.DataPoints) != 1 || g.DataPoints[0].Value != 2 {
		t.Errorf("breaker state = %+v, want a gauge at 2", m["retry.breaker.state"].Data)
	}
}

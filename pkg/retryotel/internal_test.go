package retryotel

import (
	"context"
	"errors"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/tx0tx/retry/pkg/retry"
)

func newTestObserver(t *testing.T) (*observer, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })
	o, err := newObserver(WithMeterProvider(mp))
	if err != nil {
		t.Fatal(err)
	}
	return o, reader
}

func TestNoActiveSpanIsFine(t *testing.T) {
	o, _ := newTestObserver(t)
	o.observe(t.Context(), retry.Event{Kind: "gave_up", Stage: "x", Err: errors.New("boom")})
}

func TestEveryEventKindIsAccepted(t *testing.T) {
	o, reader := newTestObserver(t)
	for _, k := range []string{
		"attempt_start", "attempt_end", "retry_scheduled", "gave_up", "budget_denied",
		"breaker_transition", "hedge_launched", "hedge_won", "rejected", "nested_skipped", "from_the_future",
	} {
		o.observe(t.Context(), retry.Event{Kind: k, Stage: "x", Err: errors.New("boom"), To: "half-open"})
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if g, ok := m.Data.(metricdata.Gauge[int64]); ok && m.Name == "retry.breaker.state" {
				found = len(g.DataPoints) == 1 && g.DataPoints[0].Value == 2
			}
		}
	}
	if !found {
		t.Error("breaker state: want a gauge at 2 (half-open)")
	}
}

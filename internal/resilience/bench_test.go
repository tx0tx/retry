package resilience_test

import (
	"context"
	"testing"

	"github.com/tx0tx/retry/internal/breaker"
	"github.com/tx0tx/retry/internal/bulkhead"
	"github.com/tx0tx/retry/internal/resilience"
	"github.com/tx0tx/retry/pkg/retry"
)

func fullPipeline(tb testing.TB) *resilience.Pipeline {
	tb.Helper()
	return resilience.Must(resilience.New(
		retry.Must(retry.New()),
		breaker.Must(breaker.New()),
		bulkhead.Must(bulkhead.New(1<<20, bulkhead.WithQueue(8))),
	))
}

func ok(context.Context) error { return nil }

// C1 and C3: the full pipeline (retry with its budget, breaker, bulkhead) costs no allocation on a first-attempt success.
func TestFullPipelineDoesNotAllocateOnSuccess(t *testing.T) {
	p := fullPipeline(t)
	ctx := context.Background()
	if got := testing.AllocsPerRun(200, func() { _ = p.Run(ctx, ok) }); got != 0 {
		t.Errorf("Run allocates %v per call, want 0", got)
	}
}

// BenchmarkFullPipeline is C3: retry + budget + breaker + bulkhead, no contention.
func BenchmarkFullPipeline(b *testing.B) {
	p := fullPipeline(b)
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_ = p.Run(ctx, ok)
	}
}

// BenchmarkFullPipelineParallel is C3 under contention, one goroutine per GOMAXPROCS.
func BenchmarkFullPipelineParallel(b *testing.B) {
	p := fullPipeline(b)
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = p.Run(ctx, ok)
		}
	})
}

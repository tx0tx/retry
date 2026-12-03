package hedge_test

import (
	"context"
	"testing"
	"time"

	"github.com/tx0tx/retry/internal/hedge"
	"github.com/tx0tx/retry/internal/resilience"
)

func ok(context.Context) error { return nil }

// maxAllocsFirstAttemptWins is the measured cost of a call whose first attempt answers before the delay: the
// call state, the result channel, the attempt's context, its goroutine and the delay timer. It is a ceiling
// against regressions, not a target of zero: hedging needs a goroutine and a context per attempt (see the
// package comment) and that is the price of being able to hedge at all.
const maxAllocsFirstAttemptWins = 10

func TestAllocationsWhenTheFirstAttemptWins(t *testing.T) {
	p := pipeline(t, stage(t, hedge.Fixed(time.Hour)))
	ctx := context.Background()
	got := testing.AllocsPerRun(200, func() { _ = p.Run(ctx, ok) })
	t.Logf("first attempt wins: %v allocs/op", got)
	if got > maxAllocsFirstAttemptWins {
		t.Errorf("a call allocates %v, ceiling is %d", got, maxAllocsFirstAttemptWins)
	}
}

func BenchmarkRunFirstAttemptWins(b *testing.B) {
	p := pipeline(b, stage(b, hedge.Fixed(time.Hour)))
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_ = p.Run(ctx, ok)
	}
}

func BenchmarkRunFirstAttemptWinsParallel(b *testing.B) {
	p := pipeline(b, stage(b, hedge.Fixed(time.Hour)))
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = p.Run(ctx, ok)
		}
	})
}

// BenchmarkRunHedgeWins measures a call where the primary stalls and the hedge, launched at once because the
// primary failed transiently, answers: two attempts, two goroutines.
func BenchmarkRunHedgeWins(b *testing.B) {
	p := pipeline(b, stage(b, hedge.Fixed(time.Hour)))
	ctx := context.Background()
	op := func(_ context.Context, a resilience.Attempt) error {
		if a.Number == 1 {
			return errTransient
		}
		return nil
	}
	b.ReportAllocs()
	for b.Loop() {
		_ = p.RunAttempt(ctx, op)
	}
}

func BenchmarkQuantileObserve(b *testing.B) {
	d := hedge.Quantile(0.95, 256, time.Second)
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		d.Observe(time.Duration(i%1000) * time.Microsecond)
	}
}

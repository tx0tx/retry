package breaker_test

import (
	"context"
	"testing"

	"github.com/tx0tx/retry/internal/breaker"
)

// The closed-state path costs no allocation, for a success and for a failure that is counted.
func TestAllocationsInTheClosedState(t *testing.T) {
	ctx := context.Background()
	p := pipeline(t, stage(t, breaker.WithConsecutiveFailures(1<<30)))
	if got := testing.AllocsPerRun(200, func() { _ = p.Run(ctx, pass) }); got != 0 {
		t.Errorf("a successful call allocates %v, want 0", got)
	}
	if got := testing.AllocsPerRun(200, func() { _ = p.Run(ctx, fail) }); got != 0 {
		t.Errorf("a failed call allocates %v, want 0", got)
	}
}

// A rejection is the cheap path: no allocation either.
func TestAllocationsWhenRejecting(t *testing.T) {
	ctx := context.Background()
	p := pipeline(t, stage(t, breaker.WithConsecutiveFailures(1)))
	_ = p.Run(ctx, fail)
	if got := testing.AllocsPerRun(200, func() { _ = p.Run(ctx, pass) }); got != 0 {
		t.Errorf("a rejected call allocates %v, want 0", got)
	}
}

func BenchmarkClosed(b *testing.B) {
	p := pipeline(b, stage(b))
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_ = p.Run(ctx, pass)
	}
}

func BenchmarkRejecting(b *testing.B) {
	p := pipeline(b, stage(b, breaker.WithConsecutiveFailures(1)))
	ctx := context.Background()
	_ = p.Run(ctx, fail)
	b.ReportAllocs()
	for b.Loop() {
		_ = p.Run(ctx, pass)
	}
}

func BenchmarkClosedParallel(b *testing.B) {
	p := pipeline(b, stage(b))
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = p.Run(ctx, pass)
		}
	})
}

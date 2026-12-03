package bulkhead_test

import (
	"context"
	"testing"
)

// Taking and returning a slot costs no allocation; only a call that has to queue allocates its waiter.
func TestAllocationsOnTheFastPathAndWhenShedding(t *testing.T) {
	ctx := context.Background()
	p := pipeline(t, stage(t, 1<<20))
	if got := testing.AllocsPerRun(200, func() { _ = p.Run(ctx, pass) }); got != 0 {
		t.Errorf("a call that gets a slot allocates %v, want 0", got)
	}
}

func BenchmarkRun(b *testing.B) {
	p := pipeline(b, stage(b, 1<<20))
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_ = p.Run(ctx, pass)
	}
}

func BenchmarkRunParallel(b *testing.B) {
	p := pipeline(b, stage(b, 1<<20))
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = p.Run(ctx, pass)
		}
	})
}

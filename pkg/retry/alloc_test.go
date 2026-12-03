package retry_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
	"github.com/tx0tx/retry/pkg/retry"
)

func ok(context.Context) error { return nil }

func okValue(context.Context) (int, error) { return 1, nil }

// C1: a successful first attempt costs nothing for Run and at most one allocation for Do[T].
func TestAllocationsOnTheSuccessPath(t *testing.T) {
	p := pipeline(t, stage(t))
	ctx := context.Background()

	if got := testing.AllocsPerRun(200, func() { _ = p.Run(ctx, ok) }); got != 0 {
		t.Errorf("Run allocates %v per call, want 0", got)
	}
	if got := testing.AllocsPerRun(200, func() { _, _ = p.Do(ctx, okValue) }); got > 1 {
		t.Errorf("Do allocates %v per call, want at most 1", got)
	}
}

// C2: extra attempts cost nothing. Zero delay means no timer; the failing error is built once.
func TestAllocationsPerExtraAttempt(t *testing.T) {
	s := stage(t, retry.WithBackoff(backoff.Constant(0)), retry.WithBudget(budget.Unlimited()), retry.WithMaxAttempts(5))
	p := pipeline(t, s)
	ctx := context.Background()
	measure := func(failures int) float64 {
		return testing.AllocsPerRun(200, func() {
			n := 0
			_ = p.Run(ctx, func(context.Context) error {
				n++
				if n <= failures {
					return errTransient
				}
				return nil
			})
		})
	}
	baseline := measure(0) // the test's own closure and counter, no retries
	for _, failures := range []int{1, 2, 4} {
		if got := measure(failures); got != baseline {
			t.Errorf("%d extra attempts allocate %v per call, baseline without retries is %v", failures, got, baseline)
		}
	}
}

// The failure path allocates the Exhausted error once and nothing else.
func TestAllocationsOnGivingUp(t *testing.T) {
	p := pipeline(t, stage(t, retry.WithBackoff(backoff.Constant(0)), retry.WithBudget(budget.Unlimited())))
	ctx := context.Background()
	fail := func(context.Context) error { return errTransient }
	if got := testing.AllocsPerRun(200, func() { _ = p.Run(ctx, fail) }); got > 1 {
		t.Errorf("a call that gives up allocates %v, want 1 (the Exhausted error)", got)
	}
}

// With an observer attached, emitting an event allocates nothing.
func TestObservedSuccessDoesNotAllocate(t *testing.T) {
	var n atomic.Int64
	p, err := resilience.NewWith([]resilience.Option{resilience.WithObserver(countObserver{&n})}, stage(t))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if got := testing.AllocsPerRun(200, func() { _ = p.Run(ctx, ok) }); got != 0 {
		t.Errorf("observed Run allocates %v per call, want 0", got)
	}
	if n.Load() == 0 {
		t.Error("the observer saw no events")
	}
}

type countObserver struct{ n *atomic.Int64 }

func (c countObserver) Observe(context.Context, resilience.Event) { c.n.Add(1) }

func BenchmarkRun(b *testing.B) {
	p := pipeline(b, stage(b))
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_ = p.Run(ctx, ok)
	}
}

func BenchmarkDo(b *testing.B) {
	p := pipeline(b, stage(b))
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_, _ = p.Do(ctx, okValue)
	}
}

func BenchmarkRunObserved(b *testing.B) {
	var n atomic.Int64
	p, err := resilience.NewWith([]resilience.Option{resilience.WithObserver(countObserver{&n})}, stage(b))
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_ = p.Run(ctx, ok)
	}
}

func BenchmarkRunWithRetries(b *testing.B) {
	p := pipeline(b, stage(b, retry.WithBackoff(backoff.Constant(0)), retry.WithBudget(budget.Unlimited())))
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		first := true
		_ = p.Run(ctx, func(context.Context) error {
			if first {
				first = false
				return errTransient
			}
			return nil
		})
	}
}

func BenchmarkRunParallel(b *testing.B) {
	p := pipeline(b, stage(b))
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = p.Run(ctx, ok)
		}
	})
}

// passthrough stands in for the breaker, bulkhead and timeout stages that other packages will add, to measure
// the cost of the pipeline plumbing itself.
type passthrough struct{ name string }

func (passthrough) Wrap(next resilience.Op) resilience.Op {
	return func(ctx context.Context, a resilience.Attempt) error { return next(ctx, a) }
}

func (p passthrough) Describe() resilience.Description { return resilience.Description{Kind: p.name} }

func BenchmarkRunPipeline4Stages(b *testing.B) {
	p := pipeline(b, passthrough{"outer"}, stage(b), passthrough{"a"}, passthrough{"b"})
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_ = p.Run(ctx, ok)
	}
}

func BenchmarkDefaultClassifier(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = failure.Default(errTransient)
	}
}

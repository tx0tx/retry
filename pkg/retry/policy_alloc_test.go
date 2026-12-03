package retry_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tx0tx/retry/pkg/retry"
)

func ok(context.Context) error { return nil }

func okValue(context.Context) (int, error) { return 1, nil }

// fullPolicy is retry with its budget, a breaker and a bulkhead: the heaviest pipeline on the common path.
func fullPolicy() *retry.Policy {
	return retry.New(retry.Breaker(retry.FailureRate(0.5, 20)), retry.Bulkhead(1<<20, retry.Queue(8)))
}

// A successful first attempt costs nothing for Run, with every stage on, and at most one allocation for Do.
func TestAPolicyDoesNotAllocateOnSuccess(t *testing.T) {
	ctx := context.Background()
	for name, api := range map[string]*retry.Policy{"retry": retry.New(), "retry+breaker+bulkhead": fullPolicy()} {
		if got := testing.AllocsPerRun(200, func() { _ = api.Run(ctx, ok) }); got != 0 {
			t.Errorf("%s: Run allocates %v per call, want 0", name, got)
		}
		if got := testing.AllocsPerRun(200, func() { _, _ = retry.DoWith(ctx, api, okValue) }); got > 1 {
			t.Errorf("%s: DoWith allocates %v per call, want at most 1", name, got)
		}
	}
	if got := testing.AllocsPerRun(200, func() { _, _ = retry.Do(ctx, okValue) }); got > 1 {
		t.Errorf("Do allocates %v per call, want at most 1", got)
	}
}

// BenchmarkPolicy is the policy with every stage on, no contention.
func BenchmarkPolicy(b *testing.B) {
	api := fullPolicy()
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_ = api.Run(ctx, ok)
	}
}

// BenchmarkPolicyParallel is the same under contention, one goroutine per GOMAXPROCS.
func BenchmarkPolicyParallel(b *testing.B) {
	api := fullPolicy()
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = api.Run(ctx, ok)
		}
	})
}

// BenchmarkPolicyDo is the default policy, which allocates the result carrier.
func BenchmarkPolicyDo(b *testing.B) {
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		_, _ = retry.Do(ctx, okValue)
	}
}

// A call the open breaker rejects costs no allocation, and returns the ErrOpen sentinel itself.
func TestAnOpenBreakerRejectsWithoutAllocating(t *testing.T) {
	ctx := context.Background()
	trip := retry.Breaker(retry.ConsecutiveFailures(1), retry.OpenFor(time.Hour))
	for name, p := range map[string]*retry.Policy{
		"one attempt": retry.New(retry.Attempts(1), trip),
		"default":     retry.New(retry.NoBackoff(), trip),
	} {
		_ = p.Run(ctx, func(context.Context) error { return errors.New("boom") })
		var err error
		if got := testing.AllocsPerRun(200, func() { err = p.Run(ctx, ok) }); got != 0 {
			t.Errorf("%s: a rejected call allocates %v, want 0", name, got)
		}
		if err != retry.ErrOpen { //nolint:errorlint // the sentinel itself is the documented result
			t.Errorf("%s: got %v, want the ErrOpen sentinel", name, err)
		}
	}
}

// A rejection of a later attempt keeps the history: the call returns an Exhausted that wraps ErrOpen.
func TestARejectedRetryKeepsTheHistory(t *testing.T) {
	p := retry.New(retry.Attempts(3), retry.NoBackoff(), retry.Breaker(retry.ConsecutiveFailures(1), retry.OpenFor(time.Hour)))
	err := p.Run(context.Background(), func(context.Context) error { return errors.New("boom") })
	x, ok := errors.AsType[*retry.Exhausted](err)
	if !ok {
		t.Fatalf("got %T %v, want *Exhausted", err, err)
	}
	if !errors.Is(err, retry.ErrOpen) || x.Attempts() != 2 {
		t.Errorf("got %v after %d attempts, want ErrOpen after 2", err, x.Attempts())
	}
}

// NoBackoff retries at once.
func TestNoBackoffRetriesWithoutWaiting(t *testing.T) {
	p := retry.New(retry.Attempts(5), retry.NoBackoff(), retry.NoBudget())
	calls := 0
	start := time.Now()
	err := p.Run(context.Background(), func(context.Context) error {
		calls++
		if calls < 5 {
			return errors.New("boom")
		}
		return nil
	})
	if err != nil || calls != 5 {
		t.Fatalf("got %v after %d calls, want success after 5", err, calls)
	}
	if time.Since(start) > 50*time.Millisecond {
		t.Errorf("took %v, want no waiting", time.Since(start))
	}
}

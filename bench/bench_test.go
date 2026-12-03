package bench

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v5"
	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/circuitbreaker"
	"github.com/failsafe-go/failsafe-go/retrypolicy"
	"github.com/sony/gobreaker/v2"

	"github.com/tx0tx/retry/pkg/retry"
)

// Every scenario uses zero-delay, deterministic settings so that time does not dominate. The libraries are
// driven the way their documentation drives them: a policy or breaker built once, a call per iteration.
//
// retry.Backoff refuses a zero base, so the retry benchmarks give it 1ns, whose full jitter is 0 or 1ns.

var (
	errBoom = errors.New("boom")
	ctx     = context.Background()
)

// flaky fails the first fails calls after reset, then succeeds. One value per benchmark, so the closure
// handed to a library is built once and costs no allocation per iteration.
type flaky struct{ n, fails int }

func (f *flaky) call() error {
	f.n++
	if f.n <= f.fails {
		return errBoom
	}
	return nil
}

// (a) success on the first attempt.

func BenchmarkSuccessFirstAttempt(b *testing.B) {
	b.Run("tx0tx", func(b *testing.B) {
		p := retry.New(retry.Backoff(time.Nanosecond, time.Nanosecond))
		fn := func(context.Context) error { return nil }
		b.ReportAllocs()
		for b.Loop() {
			if err := p.Run(ctx, fn); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("backoff", func(b *testing.B) {
		op := func() (struct{}, error) { return struct{}{}, nil }
		b.ReportAllocs()
		for b.Loop() {
			if _, err := backoff.Retry(ctx, op, backoff.WithBackOff(&backoff.ZeroBackOff{}), backoff.WithMaxTries(3)); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("failsafe", func(b *testing.B) {
		rp := retrypolicy.NewBuilder[struct{}]().WithMaxAttempts(3).Build()
		ex := failsafe.With(rp)
		fn := func() error { return nil }
		b.ReportAllocs()
		for b.Loop() {
			if err := ex.Run(fn); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// (b) two failures, then success, with no backoff. The tx0tx budget is off: with it on, the benchmark would
// run out of retries after a few calls and measure the refusal instead; the other libraries have no budget here.

func BenchmarkTwoFailuresThenSuccess(b *testing.B) {
	b.Run("tx0tx", func(b *testing.B) {
		p := retry.New(retry.Attempts(3), retry.Backoff(time.Nanosecond, time.Nanosecond), retry.NoBudget())
		f := &flaky{fails: 2}
		fn := func(context.Context) error { return f.call() }
		b.ReportAllocs()
		for b.Loop() {
			f.n = 0
			if err := p.Run(ctx, fn); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("backoff", func(b *testing.B) {
		f := &flaky{fails: 2}
		op := func() (struct{}, error) { return struct{}{}, f.call() }
		b.ReportAllocs()
		for b.Loop() {
			f.n = 0
			if _, err := backoff.Retry(ctx, op, backoff.WithBackOff(&backoff.ZeroBackOff{}), backoff.WithMaxTries(3)); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("failsafe", func(b *testing.B) {
		ex := failsafe.With(retrypolicy.NewBuilder[struct{}]().WithMaxAttempts(3).Build())
		f := &flaky{fails: 2}
		fn := f.call
		b.ReportAllocs()
		for b.Loop() {
			f.n = 0
			if err := ex.Run(fn); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// The breakers below never trip on a success, and are built so that they cannot trip at all in (c) and (e).

func newTxBreaker(openFor time.Duration, opts ...retry.BreakerOption) *retry.Policy {
	return retry.New(retry.Attempts(1), retry.Breaker(append([]retry.BreakerOption{retry.OpenFor(openFor)}, opts...)...))
}

// (c) breaker closed, hot path.

func BenchmarkBreakerClosed(b *testing.B) {
	b.Run("tx0tx", func(b *testing.B) {
		p := newTxBreaker(time.Hour, retry.FailureRate(0.5, 20))
		fn := func(context.Context) error { return nil }
		b.ReportAllocs()
		for b.Loop() {
			if err := p.Run(ctx, fn); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("gobreaker", func(b *testing.B) {
		cb := gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{Timeout: time.Hour})
		fn := func() (struct{}, error) { return struct{}{}, nil }
		b.ReportAllocs()
		for b.Loop() {
			if _, err := cb.Execute(fn); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("failsafe", func(b *testing.B) {
		cb := circuitbreaker.NewBuilder[struct{}]().WithFailureRateThreshold(0.5, 20, 10*time.Second).WithDelay(time.Hour).Build()
		ex := failsafe.With(cb)
		fn := func() error { return nil }
		b.ReportAllocs()
		for b.Loop() {
			if err := ex.Run(fn); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// (d) breaker open: the cost of a rejection. Each breaker is tripped by one failure first and held open for an hour.

func BenchmarkBreakerOpenRejection(b *testing.B) {
	b.Run("tx0tx", func(b *testing.B) {
		p := newTxBreaker(time.Hour, retry.ConsecutiveFailures(1))
		_ = p.Run(ctx, func(context.Context) error { return errBoom })
		fn := func(context.Context) error { return nil }
		if err := p.Run(ctx, fn); !errors.Is(err, retry.ErrOpen) {
			b.Fatalf("breaker not open: %v", err)
		}
		b.ReportAllocs()
		for b.Loop() {
			_ = p.Run(ctx, fn)
		}
	})
	b.Run("gobreaker", func(b *testing.B) {
		cb := gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
			Timeout:     time.Hour,
			ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= 1 },
		})
		_, _ = cb.Execute(func() (struct{}, error) { return struct{}{}, errBoom })
		fn := func() (struct{}, error) { return struct{}{}, nil }
		if _, err := cb.Execute(fn); !errors.Is(err, gobreaker.ErrOpenState) {
			b.Fatalf("breaker not open: %v", err)
		}
		b.ReportAllocs()
		for b.Loop() {
			_, _ = cb.Execute(fn)
		}
	})
	b.Run("failsafe", func(b *testing.B) {
		cb := circuitbreaker.NewBuilder[struct{}]().WithFailureThreshold(1).WithDelay(time.Hour).Build()
		ex := failsafe.With(cb)
		_ = ex.Run(func() error { return errBoom })
		fn := func() error { return nil }
		if err := ex.Run(fn); !errors.Is(err, circuitbreaker.ErrOpen) {
			b.Fatalf("breaker not open: %v", err)
		}
		b.ReportAllocs()
		for b.Loop() {
			_ = ex.Run(fn)
		}
	})
}

// (e) parallel success through a breaker. b.Loop has no parallel form; RunParallel is the standard one.

func BenchmarkBreakerParallel(b *testing.B) {
	b.Run("tx0tx", func(b *testing.B) {
		p := newTxBreaker(time.Hour, retry.FailureRate(0.5, 20))
		fn := func(context.Context) error { return nil }
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if err := p.Run(ctx, fn); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
	b.Run("gobreaker", func(b *testing.B) {
		cb := gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{Timeout: time.Hour})
		fn := func() (struct{}, error) { return struct{}{}, nil }
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := cb.Execute(fn); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
	b.Run("failsafe", func(b *testing.B) {
		cb := circuitbreaker.NewBuilder[struct{}]().WithFailureRateThreshold(0.5, 20, 10*time.Second).WithDelay(time.Hour).Build()
		ex := failsafe.With(cb)
		fn := func() error { return nil }
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if err := ex.Run(fn); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}

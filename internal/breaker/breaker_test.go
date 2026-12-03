package breaker_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tx0tx/retry/internal/randx"
	"github.com/tx0tx/retry/internal/breaker"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
	"github.com/tx0tx/retry/pkg/retry"
)

var errBoom = errors.New("boom")

func stage(t testing.TB, opts ...breaker.Option) *breaker.Stage {
	t.Helper()
	s, err := breaker.New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func pipeline(t testing.TB, s ...resilience.Stage) *resilience.Pipeline {
	t.Helper()
	p, err := resilience.New(s...)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func fail(context.Context) error { return errBoom }

func pass(context.Context) error { return nil }

// trip opens a breaker built with WithConsecutiveFailures(n) by failing n calls.
func trip(t *testing.T, p *resilience.Pipeline, n int) {
	t.Helper()
	for range n {
		if err := p.Run(t.Context(), fail); !errors.Is(err, errBoom) {
			t.Fatalf("err = %v, want boom", err)
		}
	}
}

func withRandx(t *testing.T, f func(int64) int64) {
	t.Helper()
	old := randx.Int64N
	randx.Int64N = f
	t.Cleanup(func() { randx.Int64N = old })
}

type recorder struct {
	mu     sync.Mutex
	events []resilience.Event
}

func (r *recorder) Observe(_ context.Context, e resilience.Event) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

func (r *recorder) kinds() []resilience.EventKind {
	r.mu.Lock()
	defer r.mu.Unlock()
	ks := make([]resilience.EventKind, 0, len(r.events))
	for i := range r.events {
		ks = append(ks, r.events[i].Kind)
	}
	return ks
}

func TestOpenBreakerRejectsWithoutCallingAndAdvisesPermanent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := stage(t, breaker.WithConsecutiveFailures(2))
		p := pipeline(t, s)
		trip(t, p, 2)
		calls := 0
		err := p.Run(t.Context(), func(context.Context) error { calls++; return nil })
		if !errors.Is(err, breaker.ErrOpen) {
			t.Fatalf("err = %v, want ErrOpen", err)
		}
		if calls != 0 {
			t.Errorf("the operation ran %d times behind an open breaker", calls)
		}
		adv, ok := errors.AsType[failure.Adviser](err)
		if !ok || adv.RetryAdvice().Class != failure.ClassPermanent {
			t.Errorf("ErrOpen advice = %v (ok %v), want permanent", adv, ok)
		}
		if got := s.State(); got != breaker.Open {
			t.Errorf("State = %v, want open", got)
		}
	})
}

func TestBreakerRecoversThroughProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		withRandx(t, func(int64) int64 { return 0 })
		s := stage(t, breaker.WithConsecutiveFailures(2), breaker.WithOpenFor(10*time.Second, 0.2), breaker.WithProbes(2))
		p := pipeline(t, s)
		trip(t, p, 2)
		// jitter draw 0 is the low end of [8s, 12s]
		synctest.Sleep(8*time.Second - 1)
		if err := p.Run(t.Context(), pass); !errors.Is(err, breaker.ErrOpen) {
			t.Fatalf("before the period ended: err = %v, want ErrOpen", err)
		}
		synctest.Sleep(1)
		if err := p.Run(t.Context(), pass); err != nil {
			t.Fatalf("probe 1: %v", err)
		}
		if got := s.State(); got != breaker.HalfOpen {
			t.Fatalf("after one of two probes State = %v, want half-open", got)
		}
		if err := p.Run(t.Context(), pass); err != nil {
			t.Fatalf("probe 2: %v", err)
		}
		if got := s.State(); got != breaker.Closed {
			t.Fatalf("after both probes State = %v, want closed", got)
		}
	})
}

func TestHalfOpenAdmitsOnlyTheProbesUnderConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		withRandx(t, func(int64) int64 { return 0 })
		s := stage(t, breaker.WithConsecutiveFailures(1), breaker.WithOpenFor(time.Second, 0), breaker.WithProbes(3))
		p := pipeline(t, s)
		trip(t, p, 1)
		synctest.Sleep(time.Second)

		release := make(chan struct{})
		var ran, rejected atomic.Int32
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				err := p.Run(t.Context(), func(context.Context) error {
					ran.Add(1)
					<-release
					return nil
				})
				if errors.Is(err, breaker.ErrOpen) {
					rejected.Add(1)
				}
			})
		}
		synctest.Wait()
		if ran.Load() != 3 || rejected.Load() != 17 {
			t.Errorf("ran %d, rejected %d; want exactly 3 probes and 17 rejections", ran.Load(), rejected.Load())
		}
		close(release)
		wg.Wait()
		if got := s.State(); got != breaker.Closed {
			t.Errorf("State = %v, want closed after the probes succeeded", got)
		}
	})
}

func TestFailedProbeReopensForALongerPeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		withRandx(t, func(int64) int64 { return 0 })
		s := stage(t, breaker.WithConsecutiveFailures(1), breaker.WithOpenFor(time.Second, 0))
		p := pipeline(t, s)
		trip(t, p, 1)
		synctest.Sleep(time.Second)
		if err := p.Run(t.Context(), fail); !errors.Is(err, errBoom) {
			t.Fatalf("probe err = %v, want boom", err)
		}
		synctest.Sleep(time.Second) // the base period is not enough any more
		if err := p.Run(t.Context(), pass); !errors.Is(err, breaker.ErrOpen) {
			t.Fatalf("err = %v, want ErrOpen: the second period is 2s", err)
		}
		synctest.Sleep(time.Second)
		if err := p.Run(t.Context(), pass); err != nil {
			t.Fatalf("err = %v, want the probe to run after 2s", err)
		}
	})
}

func TestOutcomesThatSayNothingAboutTheBackendAreNotCounted(t *testing.T) {
	tests := []struct {
		name string
		err  func(ctx context.Context, cancel context.CancelFunc) error
	}{
		{"caller cancellation", func(ctx context.Context, cancel context.CancelFunc) error { cancel(); return ctx.Err() }},
		{"hedge loser cancellation", func(ctx context.Context, cancel context.CancelFunc) error {
			cancel()
			return context.Cause(ctx)
		}},
		{"benign not-ready error", func(context.Context, context.CancelFunc) error { return failure.NotReady(errBoom) }},
		{"permanent error", func(context.Context, context.CancelFunc) error { return failure.Permanent(errBoom) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := stage(t, breaker.WithConsecutiveFailures(2))
				p := pipeline(t, s)
				for range 10 {
					ctx, cancel := context.WithCancelCause(t.Context())
					_ = p.Run(ctx, func(ctx context.Context) error {
						return tt.err(ctx, func() { cancel(errBoom) })
					})
					cancel(nil)
				}
				if got := s.State(); got != breaker.Closed {
					t.Errorf("State = %v after ten ignored outcomes, want closed", got)
				}
			})
		})
	}
}

func TestDeadlineExpiringInsideTheCallCountsAsAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := stage(t, breaker.WithConsecutiveFailures(2))
		p := pipeline(t, s)
		slow := func(ctx context.Context) error {
			inner, cancel := context.WithTimeout(ctx, time.Second) // the client's own timeout
			defer cancel()
			<-inner.Done()
			return inner.Err()
		}
		for range 2 {
			_ = p.Run(t.Context(), slow)
		}
		if got := s.State(); got != breaker.Open {
			t.Errorf("State = %v, want open: a dependency that always times out is unhealthy", got)
		}
	})
}

func TestFailureRateCountsOnlyTheSlidingWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := stage(t, breaker.WithFailureRate(0.5, 4, 10*time.Second))
		p := pipeline(t, s)
		for range 3 {
			_ = p.Run(t.Context(), fail)
		}
		synctest.Sleep(11 * time.Second)
		_ = p.Run(t.Context(), fail)
		if got := s.State(); got != breaker.Closed {
			t.Fatalf("State = %v, want closed: three of the failures left the window", got)
		}
		for range 3 {
			_ = p.Run(t.Context(), fail)
		}
		if got := s.State(); got != breaker.Open {
			t.Errorf("State = %v, want open after 4 failures inside the window", got)
		}
	})
}

func TestSlowCallsTripTheBreaker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := stage(t, breaker.WithSlowCall(time.Second, 0.5), breaker.WithFailureRate(1, 4, 10*time.Second))
		p := pipeline(t, s)
		slow := func(context.Context) error { <-time.After(2 * time.Second); return nil }
		for range 3 {
			_ = p.Run(t.Context(), pass)
		}
		_ = p.Run(t.Context(), slow)
		_ = p.Run(t.Context(), slow)
		if got := s.State(); got != breaker.Closed {
			t.Fatalf("State = %v, want closed at 2 slow of 5", got)
		}
		_ = p.Run(t.Context(), slow)
		if got := s.State(); got != breaker.Open {
			t.Errorf("State = %v, want open at 3 slow of 6", got)
		}
	})
}

func TestOpenPeriodIsJitteredPerTrip(t *testing.T) {
	tests := []struct {
		name string
		draw func(n int64) int64
		want time.Duration
	}{
		{"lowest draw", func(int64) int64 { return 0 }, 8 * time.Second},
		{"highest draw", func(n int64) int64 { return n - 1 }, 12 * time.Second},
		{"middle draw", func(n int64) int64 { return n / 2 }, 10 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				withRandx(t, tt.draw)
				p := pipeline(t, stage(t, breaker.WithConsecutiveFailures(1), breaker.WithOpenFor(10*time.Second, 0.2)))
				trip(t, p, 1)
				synctest.Sleep(tt.want - 1)
				if err := p.Run(t.Context(), pass); !errors.Is(err, breaker.ErrOpen) {
					t.Fatalf("1ns early: err = %v, want ErrOpen", err)
				}
				synctest.Sleep(1)
				if err := p.Run(t.Context(), pass); err != nil {
					t.Fatalf("on time: err = %v, want the probe to run", err)
				}
			})
		})
	}
}

func TestRampAdmitsARisingShareAfterClosing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		draw := int64(0)
		withRandx(t, func(n int64) int64 {
			if n == 1000 {
				return draw // the ramp's roll
			}
			return 0 // jitter
		})
		s := stage(t, breaker.WithConsecutiveFailures(1), breaker.WithOpenFor(time.Second, 0), breaker.WithRamp(10*time.Second))
		p := pipeline(t, s)
		trip(t, p, 1)
		synctest.Sleep(time.Second)
		if err := p.Run(t.Context(), pass); err != nil {
			t.Fatal(err)
		}
		draw = 500 // above the 10% floor: rejected right after closing
		if err := p.Run(t.Context(), pass); !errors.Is(err, breaker.ErrOpen) {
			t.Errorf("at the start of the ramp: err = %v, want a rejection", err)
		}
		synctest.Sleep(5 * time.Second) // about 55% admitted
		if err := p.Run(t.Context(), pass); err != nil {
			t.Errorf("halfway through the ramp a roll of 500 is admitted: %v", err)
		}
		draw = 999
		synctest.Sleep(5 * time.Second)
		if err := p.Run(t.Context(), pass); err != nil {
			t.Errorf("after the ramp everything is admitted: %v", err)
		}
	})
}

func TestBreakerReportsTransitionsAndRejections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		withRandx(t, func(int64) int64 { return 0 })
		rec := &recorder{}
		s := stage(t, breaker.WithName("db"), breaker.WithConsecutiveFailures(1), breaker.WithOpenFor(time.Second, 0))
		p, err := resilience.NewWith([]resilience.Option{resilience.WithObserver(rec)}, s)
		if err != nil {
			t.Fatal(err)
		}
		_ = p.Run(t.Context(), fail)
		_ = p.Run(t.Context(), pass)
		synctest.Sleep(time.Second)
		_ = p.Run(t.Context(), pass)

		want := []resilience.EventKind{
			resilience.BreakerTransition, // closed -> open
			resilience.Rejected,
			resilience.BreakerTransition, // open -> half-open
			resilience.BreakerTransition, // half-open -> closed
		}
		got := rec.kinds()
		if len(got) != len(want) {
			t.Fatalf("events = %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("event %d = %v, want %v", i, got[i], want[i])
			}
		}
		first := rec.events[0]
		if first.Stage != "db" || breaker.State(first.From) != breaker.Closed || breaker.State(first.To) != breaker.Open {
			t.Errorf("first transition = %+v, want db closed -> open", first)
		}
	})
}

func TestAPanickingCallReleasesItsProbeSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		withRandx(t, func(int64) int64 { return 0 })
		p := pipeline(t, stage(t, breaker.WithConsecutiveFailures(1), breaker.WithOpenFor(time.Second, 0)))
		trip(t, p, 1)
		synctest.Sleep(time.Second)
		func() {
			defer func() { _ = recover() }()
			_ = p.Run(t.Context(), func(context.Context) error { panic("bug") })
		}()
		if err := p.Run(t.Context(), pass); err != nil {
			t.Errorf("err = %v, want the freed slot to admit another probe", err)
		}
	})
}

func TestRetryOutsideTheBreakerDoesNotRetryIntoIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, err := retry.New(retry.WithMaxAttempts(5), retry.WithClassifier(func(err error) failure.Advice {
			if errors.Is(err, errBoom) {
				return failure.Advice{Class: failure.ClassTransient}
			}
			return failure.Default(err)
		}))
		if err != nil {
			t.Fatal(err)
		}
		p := pipeline(t, r, stage(t, breaker.WithConsecutiveFailures(2)))
		calls := 0
		err = p.Run(t.Context(), func(context.Context) error { calls++; return errBoom })
		x, ok := errors.AsType[*retry.Exhausted](err)
		if !ok || !errors.Is(x.Reason, retry.ErrPermanent) || !errors.Is(err, breaker.ErrOpen) {
			t.Fatalf("err = %v, want an Exhausted(permanent) wrapping ErrOpen", err)
		}
		if calls != 2 {
			t.Errorf("the dependency was called %d times, want 2 before the breaker opened", calls)
		}
	})
}

func TestNewRejectsInvalidConfiguration(t *testing.T) {
	tests := []struct {
		name string
		opt  breaker.Option
	}{
		{"rate zero", breaker.WithFailureRate(0, 10, time.Second)},
		{"rate above one", breaker.WithFailureRate(1.5, 10, time.Second)},
		{"rate NaN", breaker.WithFailureRate(math.NaN(), 10, time.Second)},
		{"min calls zero", breaker.WithFailureRate(0.5, 0, time.Second)},
		{"window too short", breaker.WithFailureRate(0.5, 10, time.Millisecond)},
		{"negative consecutive", breaker.WithConsecutiveFailures(-1)},
		{"slow threshold negative", breaker.WithSlowCall(-time.Second, 0.5)},
		{"slow rate zero", breaker.WithSlowCall(time.Second, 0)},
		{"open period zero", breaker.WithOpenFor(0, 0.2)},
		{"jitter one", breaker.WithOpenFor(time.Second, 1)},
		{"jitter negative", breaker.WithOpenFor(time.Second, -0.1)},
		{"probes zero", breaker.WithProbes(0)},
		{"negative ramp", breaker.WithRamp(-time.Second)},
		{"nil classifier", breaker.WithClassifier(nil)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if s, err := breaker.New(tt.opt); !errors.Is(err, breaker.ErrInvalid) || s != nil {
				t.Errorf("New = (%v, %v), want ErrInvalid", s, err)
			}
		})
	}
}

func TestDefaultsTripOnAHighFailureRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := stage(t)
		p := pipeline(t, s)
		for range 19 {
			_ = p.Run(t.Context(), fail)
		}
		if s.State() != breaker.Closed {
			t.Fatal("tripped before the default minimum of 20 calls")
		}
		_ = p.Run(t.Context(), fail)
		if s.State() != breaker.Open {
			t.Error("did not trip at 20 failed calls")
		}
	})
}

func TestDescribeStatesTheBounds(t *testing.T) {
	d := stage(t, breaker.WithConsecutiveFailures(5), breaker.WithProbes(2), breaker.WithRamp(time.Minute)).Describe()
	if d.Kind != "breaker" || d.Multiplier > 1 {
		t.Errorf("Describe = %+v, want kind breaker and no multiplication", d)
	}
	for _, want := range []string{"5 consecutive", "2 probe", "ramp 1m0s"} {
		if !strings.Contains(d.Text, want) {
			t.Errorf("Text %q lacks %q", d.Text, want)
		}
	}
}

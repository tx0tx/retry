package retry

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
)

var (
	errBoom      = errors.New("boom")
	errTransient = failure.Transient(errBoom)
)

func configOf(opts []Option) config {
	var c config
	for _, o := range opts {
		o(&c)
	}
	return c
}

func mkStage(t testing.TB, opts ...Option) *stage {
	t.Helper()
	c := configOf(append([]Option{withClassifier(failure.Default)}, opts...)) // the classifier these tests were written for
	if c.err != nil {
		t.Fatal(c.err)
	}
	s, err := newStage(&c)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// rawAttempts sets the attempt count without the option's own check, to reach the stage's.
func rawAttempts(n int) Option { return func(c *config) { c.attempts = n } }

func pipeline(t testing.TB, s ...resilience.Stage) *resilience.Pipeline {
	t.Helper()
	p, err := resilience.New(s...)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// failTimes returns an operation that fails with err n times and then succeeds, and its call counter.
func failTimes(n int, err error) (func(context.Context) error, *int) {
	calls := new(int)
	return func(context.Context) error {
		*calls++
		if *calls <= n {
			return err
		}
		return nil
	}, calls
}

func exhausted(t testing.TB, err error) *Exhausted {
	t.Helper()
	x, ok := errors.AsType[*Exhausted](err)
	if !ok {
		t.Fatalf("err = %v (%T), want *Exhausted", err, err)
	}
	return x
}

func TestFirstAttemptSuccessCallsOnceAndWaitsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, mkStage(t))
		fn, calls := failTimes(0, nil)
		start := time.Now()
		if err := p.Run(t.Context(), fn); err != nil {
			t.Fatal(err)
		}
		if *calls != 1 || time.Since(start) != 0 {
			t.Errorf("calls = %d, waited %v; want 1 call and no wait", *calls, time.Since(start))
		}
	})
}

func TestRetriesWaitTheBackoffInVirtualTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, mkStage(t, withBackoff(backoff.Schedule(time.Second, 3*time.Second))))
		fn, calls := failTimes(2, errTransient)
		start := time.Now()
		if err := p.Run(t.Context(), fn); err != nil {
			t.Fatal(err)
		}
		if *calls != 3 {
			t.Errorf("calls = %d, want 3", *calls)
		}
		if got := time.Since(start); got != 4*time.Second {
			t.Errorf("waited %v, want 1s + 3s", got)
		}
	})
}

func TestDoReturnsTheValueOfTheSuccessfulAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, mkStage(t, withBackoff(backoff.Constant(time.Millisecond))))
		n := 0
		got, err := p.Do(t.Context(), func(context.Context) (int, error) {
			n++
			if n < 3 {
				return -1, errTransient
			}
			return n, nil
		})
		if err != nil || got != 3 {
			t.Errorf("Do = (%d, %v), want (3, nil)", got, err)
		}
	})
}

func TestAttemptMetadataAdvances(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, mkStage(t, withBackoff(backoff.Constant(time.Millisecond))))
		var seen []resilience.Attempt
		_ = p.RunAttempt(t.Context(), func(_ context.Context, a resilience.Attempt) error {
			seen = append(seen, a)
			if a.Number < 3 {
				return errTransient
			}
			return nil
		})
		if len(seen) != 3 {
			t.Fatalf("saw %d attempts, want 3", len(seen))
		}
		for i, a := range seen {
			if a.Number != i+1 || a.Retry != i {
				t.Errorf("attempt %d = {Number:%d Retry:%d}", i, a.Number, a.Retry)
			}
			if (i == 0) != (a.Prev == nil) {
				t.Errorf("attempt %d has Prev = %v", i, a.Prev)
			}
			if !a.Nested() {
				t.Errorf("attempt %d is not marked as running inside a retry", i)
			}
		}
	})
}

func TestStopReasons(t *testing.T) {
	deadlineErr := context.DeadlineExceeded
	tests := []struct {
		name         string
		opts         []Option
		err          error
		wantReason   error
		wantAttempts int
	}{
		{"unclassified error stops at once", nil, errBoom, errUnclassified, 1},
		{"permanent error stops at once", nil, failure.Permanent(errBoom), errPermanent, 1},
		{"bare deadline error is permanent", nil, deadlineErr, errPermanent, 1},
		{"transient error stops at the attempt limit", []Option{Attempts(4)}, errTransient, errMaxAttempts, 4},
		{"one attempt means no retry", []Option{Attempts(1)}, errTransient, errMaxAttempts, 1},
		{"a custom classifier can retry everything", []Option{withClassifier(failure.FromPredicate(func(error) bool { return true }))}, errBoom, errMaxAttempts, 3},
		{"a server hint above the limit stops instead of clamping", nil, failure.Throttled(errBoom, time.Minute), errHintTooLong, 1},
		{"the hint limit is configurable", []Option{withMaxHinted(2 * time.Minute)}, failure.Throttled(errBoom, time.Minute), errMaxAttempts, 3},
		{"max elapsed counts the wait that would come next", []Option{withMaxElapsed(5 * time.Second), withBackoff(backoff.Constant(10 * time.Second))}, errTransient, errMaxElapsed, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				opts := append([]Option{withBackoff(backoff.Constant(time.Millisecond)), withBudget(budget.Unlimited())}, tt.opts...)
				p := pipeline(t, mkStage(t, opts...))
				fn, calls := failTimes(100, tt.err)
				err := p.Run(t.Context(), fn)
				x := exhausted(t, err)
				if !errors.Is(err, tt.wantReason) || !errors.Is(x.reason, tt.wantReason) {
					t.Errorf("reason = %v, want %v", x.reason, tt.wantReason)
				}
				if x.attempts != tt.wantAttempts || *calls != tt.wantAttempts {
					t.Errorf("attempts = %d (calls %d), want %d", x.attempts, *calls, tt.wantAttempts)
				}
				if !errors.Is(err, tt.err) {
					t.Errorf("errors.Is(err, last error) is false for %v", err)
				}
			})
		})
	}
}

func TestExhaustedKeepsTheLastFiveErrorsOldestFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, mkStage(t, Attempts(8), withBudget(budget.Unlimited()), withBackoff(backoff.Constant(time.Millisecond))))
		n := 0
		err := p.Run(t.Context(), func(context.Context) error {
			n++
			return failure.Transient(fmt.Errorf("failure %d", n))
		})
		x := exhausted(t, err)
		var nums []int
		var msgs []string
		for attempt, e := range x.History() {
			nums = append(nums, attempt)
			msgs = append(msgs, e.Error())
		}
		if !slices.Equal(nums, []int{4, 5, 6, 7, 8}) {
			t.Errorf("history attempts = %v, want 4..8", nums)
		}
		if msgs[0] != "failure 4" || msgs[4] != "failure 8" {
			t.Errorf("history = %v", msgs)
		}
		if x.attempts != 8 {
			t.Errorf("Attempts = %d, want 8 (history is bounded, the count is not)", x.attempts)
		}
	})
}

func TestExhaustedHistoryStopsWhenTheConsumerStops(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, mkStage(t, withBudget(budget.Unlimited()), withBackoff(backoff.Constant(time.Millisecond))))
		x := exhausted(t, p.Run(t.Context(), func(context.Context) error { return errTransient }))
		n := 0
		for range x.History() {
			n++
			break
		}
		if n != 1 {
			t.Errorf("consumed %d, want 1", n)
		}
	})
}

func TestExhaustedMessageNamesReasonAttemptsAndCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, mkStage(t, withBudget(budget.Unlimited()), withBackoff(backoff.Constant(time.Second))))
		err := p.Run(t.Context(), func(context.Context) error { return errTransient })
		want := "retry: max attempts reached after 3 attempts over 2s: boom"
		if err.Error() != want {
			t.Errorf("Error() = %q, want %q", err.Error(), want)
		}
	})
}

func TestBudgetDeniesRetriesBeyondTheRatio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, err := budget.Ratio(0.1, 1)
		if err != nil {
			t.Fatal(err)
		}
		p := pipeline(t, mkStage(t, withBudget(b), withBackoff(backoff.Constant(time.Millisecond))))
		fn, calls := failTimes(1000, errTransient)

		first := exhausted(t, p.Run(t.Context(), fn)) // burst of 1: one retry, then denied
		if !errors.Is(first.reason, ErrBudget) || *calls != 2 {
			t.Errorf("first call: reason %v after %d calls, want budget denied after 2", first.reason, *calls)
		}
		second := exhausted(t, p.Run(t.Context(), fn)) // budget nearly empty: no retry at all
		if !errors.Is(second.reason, ErrBudget) || *calls != 3 {
			t.Errorf("second call: reason %v after %d total calls, want budget denied after 3", second.reason, *calls)
		}
	})
}

func TestEachStageOwnsItsDefaultBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		drain := func(s *stage) int {
			p := pipeline(t, s)
			calls := 0
			for range 30 {
				_ = p.Run(t.Context(), func(context.Context) error { calls++; return errTransient })
			}
			return calls
		}
		a := drain(mkStage(t, withBackoff(backoff.Constant(time.Millisecond))))
		b := drain(mkStage(t, withBackoff(backoff.Constant(time.Millisecond))))
		if a != b {
			t.Errorf("two fresh stages made %d and %d calls; a budget leaked between them", a, b)
		}
	})
}

// C6: under a total outage the default stage sends at most (1+ratio)*N + burst attempts.
func TestAmplificationUnderTotalOutageIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n, ratio, burst = 2000, 0.1, 10
		p := pipeline(t, mkStage(t, withBackoff(backoff.Constant(time.Millisecond))))
		attempts := 0
		for range n {
			_ = p.Run(t.Context(), func(context.Context) error { attempts++; return errTransient })
		}
		if limit := (1+ratio)*n + burst; float64(attempts) > limit {
			t.Errorf("%d attempts for %d calls, bound is %v", attempts, n, limit)
		}
		if attempts <= n {
			t.Errorf("%d attempts for %d calls: the budget never allowed a retry", attempts, n)
		}
	})
}

func TestServerAdviceShapesTheDelay(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want time.Duration
	}{
		{"retry-after longer than backoff wins", failure.Throttled(errBoom, 5*time.Second), 5 * time.Second},
		{"backoff longer than retry-after wins", failure.Throttled(errBoom, time.Millisecond), 2 * time.Second},
		{"exact advice replaces the backoff", pushback{after: 500 * time.Millisecond}, 500 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := pipeline(t, mkStage(t, withBackoff(backoff.Constant(2*time.Second))))
				fn, _ := failTimes(1, tt.err)
				start := time.Now()
				if err := p.Run(t.Context(), fn); err != nil {
					t.Fatal(err)
				}
				if got := time.Since(start); got != tt.want {
					t.Errorf("waited %v, want %v", got, tt.want)
				}
			})
		})
	}
}

type pushback struct{ after time.Duration }

func (pushback) Error() string { return "pushback" }
func (p pushback) RetryAdvice() failure.Advice {
	return failure.Advice{Class: failure.ClassThrottled, After: p.after, Exact: true}
}

func TestLaterRetriesReturnToNormalBackoffAfterAnExactHint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, mkStage(t, withBackoff(backoff.Constant(time.Second))))
		n := 0
		start := time.Now()
		err := p.Run(t.Context(), func(context.Context) error {
			n++
			switch n {
			case 1:
				return pushback{after: 10 * time.Millisecond}
			case 2:
				return errTransient
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := time.Since(start); got != 10*time.Millisecond+time.Second {
			t.Errorf("waited %v, want 10ms then 1s", got)
		}
	})
}

func TestStopsBeforeSleepingPastTheCallersDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, mkStage(t, withBackoff(backoff.Constant(10*time.Second))))
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		start := time.Now()
		fn, calls := failTimes(100, errTransient)
		err := p.Run(ctx, fn)
		x := exhausted(t, err)
		if !errors.Is(x.reason, errDeadline) || *calls != 1 {
			t.Errorf("reason %v after %d calls, want deadline after 1", x.reason, *calls)
		}
		if time.Since(start) != 0 {
			t.Errorf("slept %v before giving up; the caller keeps the time", time.Since(start))
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Error("errors.Is(err, context.DeadlineExceeded) is false for a deadline stop")
		}
	})
}

func TestCancellationDuringTheWaitStopsTheStage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, mkStage(t, withBackoff(backoff.Constant(time.Hour))))
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(time.Second, cancel)
		start := time.Now()
		fn, calls := failTimes(100, errTransient)
		err := p.Run(ctx, fn)
		x := exhausted(t, err)
		if !errors.Is(x.reason, errCanceled) || *calls != 1 {
			t.Errorf("reason %v after %d calls, want canceled after 1", x.reason, *calls)
		}
		if got := time.Since(start); got != time.Second {
			t.Errorf("returned after %v, want 1s", got)
		}
		if !errors.Is(err, context.Canceled) {
			t.Error("errors.Is(err, context.Canceled) is false")
		}
	})
}

func TestCanceledContextMakesNoAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, mkStage(t))
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(errBoom)
		fn, calls := failTimes(0, nil)
		err := p.Run(ctx, fn)
		if x := exhausted(t, err); !errors.Is(x.reason, errCanceled) || x.attempts != 0 {
			t.Errorf("reason %v attempts %d, want canceled with 0 attempts", x.reason, x.attempts)
		}
		if *calls != 0 || !errors.Is(err, errBoom) {
			t.Errorf("calls = %d, errors.Is(err, cause) = %v; want 0 calls and the context cause kept", *calls, errors.Is(err, errBoom))
		}
	})
}

func TestCallerCancellationDuringAnAttemptIsNotRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, mkStage(t))
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		err := p.Run(ctx, func(context.Context) error {
			calls++
			cancel()
			return failure.Transient(context.Canceled)
		})
		if x := exhausted(t, err); !errors.Is(x.reason, errCanceled) || calls != 1 {
			t.Errorf("reason %v after %d calls, want canceled after 1", x.reason, calls)
		}
	})
}

func TestAttemptTimeoutCauseIsRetriedWhileTheCallerIsLive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, mkStage(t, withBackoff(backoff.Constant(time.Millisecond))))
		fn, calls := failTimes(1, fmt.Errorf("get: %w", failure.ErrAttemptTimeout))
		if err := p.Run(t.Context(), fn); err != nil || *calls != 2 {
			t.Errorf("err = %v after %d calls, want success after 2", err, *calls)
		}
	})
}

func TestNestedStageMakesASingleAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recorder{}
		outer := mkStage(t, Name("outer"), Attempts(2), withBackoff(backoff.Constant(time.Millisecond)), withBudget(budget.Unlimited()))
		inner := mkStage(t, Name("inner"), Attempts(3), withBackoff(backoff.Constant(time.Millisecond)), withBudget(budget.Unlimited()))
		p, err := resilience.NewWith([]resilience.Option{resilience.WithObserver(rec)}, outer, inner)
		if err != nil {
			t.Fatal(err)
		}
		if p.MaxAttempts() != 2 {
			t.Errorf("MaxAttempts = %d, want 2: the guarded inner stage does not multiply", p.MaxAttempts())
		}
		calls := 0
		_ = p.Run(t.Context(), func(context.Context) error { calls++; return errTransient })
		if calls != 2 {
			t.Errorf("calls = %d, want 2 (outer attempts only)", calls)
		}
		if n := rec.count(resilience.NestedSkipped); n != 2 {
			t.Errorf("NestedSkipped events = %d, want one per outer attempt", n)
		}
	})
}

func TestAllowNestingMultiplies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		outer := mkStage(t, Attempts(2), withBackoff(backoff.Constant(time.Millisecond)), withBudget(budget.Unlimited()))
		inner := mkStage(t, Attempts(3), withNested(nestAllow), withBackoff(backoff.Constant(time.Millisecond)), withBudget(budget.Unlimited()))
		p, err := resilience.NewWith([]resilience.Option{resilience.AllowStacking()}, outer, inner)
		if err != nil {
			t.Fatal(err)
		}
		if p.MaxAttempts() != 6 {
			t.Errorf("MaxAttempts = %d, want 6", p.MaxAttempts())
		}
		calls := 0
		_ = p.Run(t.Context(), func(context.Context) error { calls++; return errTransient })
		if calls != 6 {
			t.Errorf("calls = %d, want 2*3", calls)
		}
	})
}

func TestTwoDefaultStagesAreAcceptedBecauseTheGuardKeepsThemSafe(t *testing.T) {
	if _, err := resilience.New(mkStage(t), mkStage(t)); err != nil {
		t.Errorf("New with two default retry stages: %v", err)
	}
}

type recorder struct{ events []resilience.Event }

func (r *recorder) Observe(_ context.Context, e resilience.Event) { r.events = append(r.events, e) }

func (r *recorder) count(k resilience.EventKind) int {
	n := 0
	for i := range r.events {
		if r.events[i].Kind == k {
			n++
		}
	}
	return n
}

func (r *recorder) kinds() []resilience.EventKind {
	out := make([]resilience.EventKind, len(r.events))
	for i := range r.events {
		out[i] = r.events[i].Kind
	}
	return out
}

func TestEventsDescribeARetriedCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recorder{}
		s := mkStage(t, Name("db"), withBackoff(backoff.Constant(time.Second)))
		p, err := resilience.NewWith([]resilience.Option{resilience.WithObserver(rec)}, s)
		if err != nil {
			t.Fatal(err)
		}
		fn, _ := failTimes(1, errTransient)
		if runErr := p.Run(t.Context(), fn); runErr != nil {
			t.Fatal(runErr)
		}
		want := []resilience.EventKind{
			resilience.AttemptStart, resilience.AttemptEnd, resilience.RetryScheduled,
			resilience.AttemptStart, resilience.AttemptEnd,
		}
		if got := rec.kinds(); !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v", got, want)
		}
		sched := rec.events[2]
		if sched.Delay != time.Second || sched.Stage != "db" || sched.Attempt.Number != 1 {
			t.Errorf("RetryScheduled = %+v", sched)
		}
		if end := rec.events[4]; end.Elapsed != time.Second || end.Err != nil {
			t.Errorf("final AttemptEnd = %+v, want elapsed 1s and no error", end)
		}
	})
}

func TestEventsReportGivingUpAndBudgetDenial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recorder{}
		b, err := budget.Ratio(0.1, 1)
		if err != nil {
			t.Fatal(err)
		}
		s := mkStage(t, withBudget(b), withBackoff(backoff.Constant(time.Millisecond)))
		p, err := resilience.NewWith([]resilience.Option{resilience.WithObserver(rec)}, s)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			_ = p.Run(t.Context(), func(context.Context) error { return errTransient })
		}
		if rec.count(resilience.BudgetDenied) != 2 || rec.count(resilience.GaveUp) != 2 {
			t.Errorf("events = %v, want 2 BudgetDenied and 2 GaveUp", rec.kinds())
		}
		last := rec.events[len(rec.events)-1]
		if _, ok := errors.AsType[*Exhausted](last.Err); !ok || last.Kind != resilience.GaveUp {
			t.Errorf("last event = %+v, want GaveUp carrying *Exhausted", last)
		}
	})
}

func TestUnobservedSuccessEmitsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recorder{}
		p, err := resilience.NewWith([]resilience.Option{resilience.WithObserver(rec)}, mkStage(t))
		if err != nil {
			t.Fatal(err)
		}
		if runErr := p.Run(t.Context(), func(context.Context) error { return nil }); runErr != nil {
			t.Fatal(runErr)
		}
		if len(rec.events) != 2 { // start and end are emitted; only the slog observer filters them out
			t.Errorf("events = %v", rec.kinds())
		}
	})
}

func TestGRPCStyleBudgetReceivesOutcomes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, err := budget.GRPCStyle(4, 1)
		if err != nil {
			t.Fatal(err)
		}
		p := pipeline(t, mkStage(t, withBudget(b), Attempts(5), withBackoff(backoff.Constant(time.Millisecond))))
		calls := 0
		_ = p.Run(t.Context(), func(context.Context) error { calls++; return errTransient })
		// Max 4 tokens: the first failure leaves 3 (above half, retry), the second leaves 2 (at half, refused).
		if calls != 2 {
			t.Errorf("calls = %d, want 2: the throttle should engage once the bucket is at half", calls)
		}
	})
}

func TestPermanentErrorsDoNotCountAgainstAThrottle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, err := budget.GRPCStyle(10, 1)
		if err != nil {
			t.Fatal(err)
		}
		p := pipeline(t, mkStage(t, withBudget(b)))
		for range 10 {
			_ = p.Run(t.Context(), func(context.Context) error { return failure.Permanent(errBoom) })
		}
		fn, calls := failTimes(1, errTransient)
		if runErr := p.Run(t.Context(), fn); runErr != nil || *calls != 2 {
			t.Errorf("err = %v after %d calls; permanent failures drained the throttle", runErr, *calls)
		}
	})
}

func TestInvalidConfiguration(t *testing.T) {
	tests := []struct {
		name string
		opts []Option
	}{
		{"more attempts than the hard cap", []Option{rawAttempts(11)}},
		{"negative max elapsed", []Option{withMaxElapsed(-time.Second)}},
		{"negative max hinted", []Option{withMaxHinted(-1)}},
		{"invalid backoff", []Option{withBackoff(backoff.Exponential(0, 2))}},
		{"unknown nesting mode", []Option{withNested(7)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := configOf(tt.opts)
			s, err := newStage(&c)
			if s != nil || !errors.Is(err, errInvalid) {
				t.Errorf("newStage = (%v, %v), want nil and errInvalid", s, err)
			}
		})
	}
}

func TestNilBudgetMeansTheDefault(t *testing.T) {
	c := configOf([]Option{withBudget(nil)})
	if _, err := newStage(&c); err != nil {
		t.Errorf("WithBudget(nil): %v", err)
	}
}

func TestDescribeStatesBoundsAndGuard(t *testing.T) {
	d := mkStage(t, Attempts(3), withBackoff(backoff.Constant(time.Second)), withMaxElapsed(time.Minute)).Describe()
	if d.Kind != "retry" || d.Multiplier != 3 || !d.Guarded {
		t.Errorf("Describe() = %+v", d)
	}
	for _, want := range []string{"up to 3 attempts", "1:1s..1s", "2:1s..1s", "max elapsed 1m0s", "single attempt when nested"} {
		if !strings.Contains(d.Text, want) {
			t.Errorf("Text = %q, missing %q", d.Text, want)
		}
	}
	if allow := mkStage(t, withNested(nestAllow)).Describe(); allow.Guarded {
		t.Error("an Allow stage must not be Guarded")
	}
}

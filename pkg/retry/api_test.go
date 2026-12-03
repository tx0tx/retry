package retry_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tx0tx/retry/pkg/retry"
)

var errBoom = errors.New("boom")

// failTimes returns an operation that fails with err n times and then succeeds, and its call counter.
func failTimes(n int, err error) (func(context.Context) (int, error), *int) {
	calls := new(int)
	return func(context.Context) (int, error) {
		*calls++
		if *calls <= n {
			return 0, err
		}
		return 42, nil
	}, calls
}

func exhausted(t testing.TB, err error) *retry.Exhausted {
	t.Helper()
	x, ok := errors.AsType[*retry.Exhausted](err)
	if !ok {
		t.Fatalf("err = %v (%T), want *retry.Exhausted", err, err)
	}
	return x
}

func TestDefaultsRetryAnyErrorAndReturnTheValue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := retry.New()
		fn, calls := failTimes(2, errBoom) // an error nobody classified
		v, err := retry.DoWith(t.Context(), api, fn)
		if err != nil || v != 42 {
			t.Fatalf("got (%v, %v), want (42, nil)", v, err)
		}
		if *calls != 3 {
			t.Errorf("calls = %d, want 3", *calls)
		}
	})
}

func TestDefaultsMakeThreeAttemptsAndKeepTheirErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := retry.New()
		fn, calls := failTimes(100, errBoom)
		v, err := retry.DoWith(t.Context(), api, fn)
		if v != 0 || !errors.Is(err, errBoom) {
			t.Fatalf("got (%v, %v), want (0, errBoom)", v, err)
		}
		x := exhausted(t, err)
		if *calls != 3 || x.Attempts() != 3 || !errors.Is(x.Last(), errBoom) {
			t.Errorf("calls = %d, Attempts = %d, Last = %v; want 3, 3, boom", *calls, x.Attempts(), x.Last())
		}
		n := 0
		for i, e := range x.History() {
			n++
			if i != n || !errors.Is(e, errBoom) {
				t.Errorf("History yielded (%d, %v) as item %d", i, e, n)
			}
		}
		if n != 3 {
			t.Errorf("History yielded %d errors, want 3", n)
		}
	})
}

func TestPermanentErrorsAreNotRetried(t *testing.T) {
	api := retry.New()
	fn, calls := failTimes(100, retry.Permanent(errBoom))
	_, err := retry.DoWith(t.Context(), api, fn)
	if *calls != 1 || !errors.Is(err, errBoom) {
		t.Errorf("calls = %d, err = %v; want 1 call and errBoom", *calls, err)
	}
	if retry.Permanent(nil) != nil {
		t.Error("Permanent(nil) must be nil")
	}
}

func TestCancelingTheCallersContextStopsRetrying(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		api := retry.New()
		calls := 0
		err := api.Run(ctx, func(context.Context) error {
			calls++
			cancel()
			return context.Canceled
		})
		if calls != 1 || !errors.Is(err, context.Canceled) {
			t.Errorf("calls = %d, err = %v; want 1 call and context.Canceled", calls, err)
		}
	})
}

func TestTheCallersDeadlineIsNotRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		calls := 0
		err := retry.New().Run(ctx, func(ctx context.Context) error {
			calls++
			<-ctx.Done()
			return ctx.Err()
		})
		if calls != 1 || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("calls = %d, err = %v; want 1 call and DeadlineExceeded", calls, err)
		}
	})
}

func TestATimedOutAttemptIsRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := retry.New(retry.Timeout(100 * time.Millisecond))
		calls := 0
		err := api.Run(t.Context(), func(ctx context.Context) error {
			calls++
			if calls == 1 {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		})
		if err != nil || calls != 2 {
			t.Errorf("err = %v, calls = %d; want nil and 2", err, calls)
		}
	})
}

func TestIfDecidesWhichErrorsAreRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errTemp := errors.New("temporary")
		api := retry.New(retry.If(func(err error) bool { return errors.Is(err, errTemp) }))

		fn, calls := failTimes(1, errTemp)
		if _, err := retry.DoWith(t.Context(), api, fn); err != nil || *calls != 2 {
			t.Errorf("temporary error: err = %v, calls = %d; want nil and 2", err, *calls)
		}
		fn, calls = failTimes(1, errBoom)
		if _, err := retry.DoWith(t.Context(), api, fn); !errors.Is(err, errBoom) || *calls != 1 {
			t.Errorf("other error: err = %v, calls = %d; want errBoom and 1", err, *calls)
		}
		fn, calls = failTimes(1, retry.Permanent(errTemp))
		if _, err := retry.DoWith(t.Context(), api, fn); !errors.Is(err, errTemp) || *calls != 1 {
			t.Errorf("Permanent beats If: err = %v, calls = %d; want errTemp and 1", err, *calls)
		}
	})
}

func TestAfterSetsAFloorOnTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := retry.New(retry.Backoff(time.Millisecond, 2*time.Millisecond))
		fn, _ := failTimes(1, retry.After(errBoom, 5*time.Second))
		start := time.Now()
		if _, err := retry.DoWith(t.Context(), api, fn); err != nil {
			t.Fatal(err)
		}
		if got := time.Since(start); got < 5*time.Second {
			t.Errorf("waited %v, want at least 5s", got)
		}
		if retry.After(nil, time.Second) != nil {
			t.Error("After(nil, d) must be nil")
		}
	})
}

func TestTheBudgetStopsRetriesAndTheNoBudgetOptionRemovesIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := func(api *retry.Policy) (denied bool) {
			for range 40 {
				fn, _ := failTimes(100, errBoom)
				if _, err := retry.DoWith(t.Context(), api, fn); errors.Is(err, retry.ErrBudget) {
					return true
				}
			}
			return false
		}
		if !run(retry.New(retry.Attempts(3))) {
			t.Error("the default 10% budget never denied a retry")
		}
		if run(retry.New(retry.Attempts(3), retry.NoBudget())) {
			t.Error("NoBudget denied a retry")
		}
	})
}

func TestAnOpenBreakerRejectsAndIsNotRetriedInto(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := retry.New(retry.Attempts(5), retry.NoBudget(), retry.Breaker(retry.ConsecutiveFailures(2)))
		calls := 0
		err := api.Run(t.Context(), func(context.Context) error { calls++; return errBoom })
		if calls != 2 || !errors.Is(err, retry.ErrOpen) {
			t.Fatalf("calls = %d, err = %v; want 2 calls then ErrOpen", calls, err)
		}
		before := calls
		err = api.Run(t.Context(), func(context.Context) error { calls++; return nil })
		if calls != before || !errors.Is(err, retry.ErrOpen) {
			t.Errorf("an open breaker called the operation (calls %d -> %d) or returned %v", before, calls, err)
		}
	})
}

func TestAFullBulkheadShedsWithErrFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := retry.New(retry.Bulkhead(1))
		release := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			_ = api.Run(t.Context(), func(context.Context) error { <-release; return nil })
		})
		synctest.Wait()
		called := false
		err := api.Run(t.Context(), func(context.Context) error { called = true; return nil })
		if called || !errors.Is(err, retry.ErrFull) {
			t.Errorf("called = %v, err = %v; want a shed call with ErrFull", called, err)
		}
		close(release)
		wg.Wait()
	})
}

func TestABulkheadQueueWaitsForASlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := retry.New(retry.Bulkhead(1, retry.Queue(1), retry.MaxWait(time.Second)))
		release := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			_ = api.Run(t.Context(), func(context.Context) error { <-release; return nil })
		})
		synctest.Wait()
		errc := make(chan error, 1)
		wg.Go(func() { errc <- api.Run(t.Context(), func(context.Context) error { return nil }) })
		synctest.Wait()
		close(release)
		wg.Wait()
		if err := <-errc; err != nil {
			t.Errorf("a queued call failed: %v", err)
		}
	})
}

func TestAHedgeAnswersWhenTheFirstAttemptIsSlow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := retry.New(retry.Idempotent(), retry.Hedge(50*time.Millisecond))
		var mu sync.Mutex
		calls := 0
		start := time.Now()
		v, err := retry.DoWith(t.Context(), api, func(ctx context.Context) (string, error) {
			mu.Lock()
			calls++
			n := calls
			mu.Unlock()
			if n == 1 {
				select {
				case <-time.After(10 * time.Second):
					return "slow", nil
				case <-ctx.Done():
					return "", context.Cause(ctx)
				}
			}
			return "hedge", nil
		})
		if err != nil || v != "hedge" {
			t.Fatalf("got (%q, %v), want (\"hedge\", nil)", v, err)
		}
		if got := time.Since(start); got != 50*time.Millisecond {
			t.Errorf("took %v, want the 50ms hedge delay", got)
		}
	})
}

func TestOnRetryReportsEachScheduledRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got []retry.Event
		api := retry.New(retry.OnRetry(func(e retry.Event) { got = append(got, e) }))
		fn, _ := failTimes(2, errBoom)
		if _, err := retry.DoWith(t.Context(), api, fn); err != nil {
			t.Fatal(err)
		}
		if len(got) != 2 {
			t.Fatalf("OnRetry called %d times, want 2", len(got))
		}
		for i, e := range got {
			if e.Attempt != i+1 || !errors.Is(e.Err, errBoom) || e.Delay <= 0 || e.Kind != "retry_scheduled" {
				t.Errorf("event %d = %+v", i, e)
			}
		}
	})
}

func TestObserveSeesEveryEventKind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		kinds := map[string]int{}
		api := retry.New(retry.Observe(func(_ context.Context, e retry.Event) { kinds[e.Kind]++ }))
		fn, _ := failTimes(1, errBoom)
		if _, err := retry.DoWith(t.Context(), api, fn); err != nil {
			t.Fatal(err)
		}
		for _, k := range []string{"attempt_start", "attempt_end", "retry_scheduled"} {
			if kinds[k] == 0 {
				t.Errorf("no %q event; saw %v", k, kinds)
			}
		}
	})
}

func TestSlogLogsRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		api := retry.New(retry.Name("payments"), retry.Slog(logger))
		fn, _ := failTimes(1, errBoom)
		if _, err := retry.DoWith(t.Context(), api, fn); err != nil {
			t.Fatal(err)
		}
		if out := buf.String(); !strings.Contains(out, "retrying") || !strings.Contains(out, "payments") {
			t.Errorf("log = %q, want a \"retrying\" line naming the policy", out)
		}
	})
}

func TestRunAttemptTellsTheAttemptNumber(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var seen []retry.Attempt
		err := retry.New().RunAttempt(t.Context(), func(_ context.Context, a retry.Attempt) error {
			seen = append(seen, a)
			if a.Number < 3 {
				return errBoom
			}
			return nil
		})
		if err != nil || len(seen) != 3 {
			t.Fatalf("err = %v, attempts = %d; want nil and 3", err, len(seen))
		}
		if seen[0].Retry != 0 || seen[2].Retry != 2 || seen[2].Prev == nil || seen[0].Prev != nil {
			t.Errorf("attempts = %+v", seen)
		}
	})
}

func TestExplainDescribesTheWorstCase(t *testing.T) {
	out := retry.New(retry.Attempts(4), retry.Breaker(retry.ConsecutiveFailures(3))).Explain()
	for _, want := range []string{"up to 4 attempts", "breaker", "worst case: 4"} {
		if !strings.Contains(out, want) {
			t.Errorf("Explain() = %q, missing %q", out, want)
		}
	}
}

func TestInvalidOptionsPanicAtNew(t *testing.T) {
	tests := []struct {
		name string
		opts []retry.Option
		want string
	}{
		{"zero attempts", []retry.Option{retry.Attempts(0)}, "retry.Attempts"},
		{"too many attempts", []retry.Option{retry.Attempts(11)}, "retry.Attempts"},
		{"zero base backoff", []retry.Option{retry.Backoff(0, time.Second)}, "retry.Backoff"},
		{"max below base", []retry.Option{retry.Backoff(time.Second, time.Millisecond)}, "retry.Backoff"},
		{"zero timeout", []retry.Option{retry.Timeout(0)}, "retry.Timeout"},
		{"zero budget", []retry.Option{retry.Budget(0)}, "retry.Budget"},
		{"budget above one", []retry.Option{retry.Budget(1.5)}, "retry.Budget"},
		{"nil classifier", []retry.Option{retry.If(nil)}, "retry.If"},
		{"nil OnRetry", []retry.Option{retry.OnRetry(nil)}, "retry.OnRetry"},
		{"nil Observe", []retry.Option{retry.Observe(nil)}, "retry.Observe"},
		{"nil option", []retry.Option{nil}, "nil Option"},
		{"breaker rate above one", []retry.Option{retry.Breaker(retry.FailureRate(2, 10))}, "retry.Breaker"},
		{"zero bulkhead", []retry.Option{retry.Bulkhead(0)}, "retry.Bulkhead"},
		{"negative queue", []retry.Option{retry.Bulkhead(4, retry.Queue(-1))}, "retry.Bulkhead"},
		{"max wait without a queue", []retry.Option{retry.Bulkhead(4, retry.MaxWait(time.Second))}, "retry.Bulkhead"},
		{"zero hedge delay", []retry.Option{retry.Idempotent(), retry.Hedge(0)}, "retry.Hedge"},
		{"hedge without Idempotent", []retry.Option{retry.Hedge(time.Millisecond)}, "retry.Idempotent"},
		{"stacked attempts", []retry.Option{retry.Attempts(5), retry.Idempotent(), retry.Hedge(time.Millisecond)}, "AllowStacking"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				r := recover()
				msg := fmt.Sprint(r)
				if r == nil || !strings.HasPrefix(msg, "retry.New: ") || !strings.Contains(msg, tc.want) {
					t.Errorf("New panicked with %q, want a message starting \"retry.New: \" and mentioning %q", msg, tc.want)
				}
			}()
			retry.New(tc.opts...)
		})
	}
}

func TestAllowStackingAcceptsAttemptsTimesHedges(t *testing.T) {
	api := retry.New(retry.Attempts(5), retry.Idempotent(), retry.Hedge(time.Millisecond), retry.AllowStacking())
	if !strings.Contains(api.Explain(), "worst case: 10") {
		t.Errorf("Explain() = %q, want a worst case of 10", api.Explain())
	}
}

func TestDoWithAZeroValueOnFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v, err := retry.DoWith(t.Context(), retry.New(retry.Attempts(1)), func(context.Context) (*int, error) {
			return new(int), errBoom
		})
		if v != nil || !errors.Is(err, errBoom) {
			t.Errorf("got (%v, %v), want (nil, errBoom)", v, err)
		}
	})
}

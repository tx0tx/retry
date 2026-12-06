package retry_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tx0tx/retry/pkg/retry"
)

func TestForeverRunsUntilTheFunctionIsDone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		err := retry.Forever(t.Context(), func(context.Context) error {
			calls++
			if calls < 15 {
				return errBoom
			}
			return nil
		})
		if err != nil || calls != 15 {
			t.Errorf("err = %v after %d calls, want nil after 15: there is no attempt limit", err, calls)
		}
	})
}

func TestForeverStopsOnAPermanentError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		err := retry.Forever(t.Context(), func(context.Context) error {
			calls++
			return retry.Permanent(errBoom)
		})
		if !errors.Is(err, errBoom) || calls != 1 {
			t.Errorf("err = %v after %d calls, want errBoom after 1", err, calls)
		}
	})
}

func TestForeverReturnsTheContextErrorWhenItEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		err := retry.Forever(ctx, func(context.Context) error {
			calls++
			if calls == 3 {
				cancel()
			}
			return errBoom
		})
		if !errors.Is(err, context.Canceled) || calls != 3 {
			t.Errorf("err = %v after %d calls, want context.Canceled after 3", err, calls)
		}
	})
}

func TestForeverNeverRunsWithADoneContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := retry.Forever(ctx, func(context.Context) error {
		t.Error("fn ran with a done context")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

func TestForeverCancelEndsTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error)
		go func() {
			done <- retry.Forever(ctx, func(context.Context) error { return retry.After(errBoom, time.Hour) })
		}()
		synctest.Wait()
		start := time.Now()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want context.Canceled", err)
		}
		if waited := time.Since(start); waited != 0 {
			t.Errorf("returned %v after cancel, want at once", waited)
		}
	})
}

func TestForeverHonoursALongHintInFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var starts []time.Time
		err := retry.Forever(t.Context(), func(context.Context) error {
			starts = append(starts, time.Now())
			if len(starts) == 1 {
				return retry.After(errBoom, 5*time.Minute)
			}
			return nil
		}, retry.Backoff(time.Millisecond, time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if gap := starts[1].Sub(starts[0]); gap < 5*time.Minute {
			t.Errorf("waited %v, want the 5m hint in full", gap)
		}
	})
}

func TestForeverBackoffGrowsAndNoBackoffWaitsNot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := func(opts ...retry.Option) time.Duration {
			start, calls := time.Now(), 0
			_ = retry.Forever(t.Context(), func(context.Context) error {
				calls++
				if calls <= 8 {
					return errBoom
				}
				return nil
			}, opts...)
			return time.Since(start)
		}
		if got := run(retry.NoBackoff()); got != 0 {
			t.Errorf("NoBackoff waited %v, want none", got)
		}
		// Eight waits with full jitter capped at 1s: the upper bound is the sum of the ceilings.
		if got := run(retry.Backoff(time.Second, time.Second)); got > 8*time.Second {
			t.Errorf("waited %v, want at most 8s", got)
		}
	})
}

func TestForeverResetsTheBackoffAfterAStableRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// A constant-ceiling backoff with full jitter cannot tell a reset apart, so use a steep one and look
		// at the wait that follows a long, healthy run: it must be within the first step's ceiling.
		var ends, starts []time.Time
		err := retry.Forever(t.Context(), func(context.Context) error {
			starts = append(starts, time.Now())
			switch len(starts) {
			case 6:
				<-time.After(time.Hour) // a healthy run, in virtual time
			case 7:
				return nil
			}
			ends = append(ends, time.Now())
			return errBoom
		}, retry.Backoff(time.Second, time.Hour), retry.StableAfter(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if gap := starts[6].Sub(ends[5]); gap > time.Second {
			t.Errorf("waited %v after a stable run, want at most the first step's 1s", gap)
		}
	})
}

func TestForeverRefusesOptionsThatDoNotApply(t *testing.T) {
	tests := []struct {
		name string
		opts []retry.Option
		want string
	}{
		{"attempts", []retry.Option{retry.Attempts(3)}, "only Backoff"},
		{"slog", []retry.Option{retry.Slog(nil)}, "only Backoff"},
		{"negative stable", []retry.Option{retry.StableAfter(-time.Second)}, "retry.StableAfter"},
		{"nil option", []retry.Option{nil}, "nil Option"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				msg := fmt.Sprint(recover())
				if !strings.HasPrefix(msg, "retry.Forever: ") || !strings.Contains(msg, tc.want) {
					t.Errorf("Forever panicked with %q, want \"retry.Forever: \" and %q", msg, tc.want)
				}
			}()
			_ = retry.Forever(t.Context(), func(context.Context) error { return nil }, tc.opts...)
		})
	}
}

func TestNewRefusesStableAfter(t *testing.T) {
	defer func() {
		if msg := fmt.Sprint(recover()); !strings.Contains(msg, "only to Forever") {
			t.Errorf("New panicked with %q, want a message that StableAfter is for Forever", msg)
		}
	}()
	retry.New(retry.StableAfter(time.Minute))
}

func ExampleForever() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	calls := 0
	err := retry.Forever(ctx, func(context.Context) error {
		calls++
		if calls < 3 {
			return errors.New("connection lost") // reconnect after a backoff
		}
		return nil // done
	}, retry.Backoff(time.Millisecond, 10*time.Millisecond), retry.StableAfter(time.Minute))
	fmt.Println(calls, err)
	// Output: 3 <nil>
}

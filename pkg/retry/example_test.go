package retry_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/tx0tx/retry/pkg/retry"
)

func ExampleDo() {
	calls := 0
	v, err := retry.Do(context.Background(), func(context.Context) (string, error) {
		calls++
		if calls < 2 {
			return "", errors.New("connection reset")
		}
		return "hello", nil
	})
	fmt.Println(v, err, calls)
	// Output: hello <nil> 2
}

func ExampleNew() {
	api := retry.New(
		retry.Attempts(5),
		retry.Backoff(time.Millisecond, 10*time.Millisecond),
		retry.Timeout(time.Second),
		retry.Breaker(retry.FailureRate(0.5, 20)),
		retry.Bulkhead(64, retry.Queue(16), retry.MaxWait(100*time.Millisecond)),
	)
	err := api.Run(context.Background(), func(context.Context) error { return nil })
	fmt.Println(err)
	// Output: <nil>
}

func ExampleNew_invalid() {
	defer func() { fmt.Println(recover()) }()
	retry.New(retry.Attempts(0))
	// Output: retry.New: retry.Attempts: must be in [1, 10], got 0
}

func ExampleDoWith() {
	api := retry.New(retry.Backoff(time.Millisecond, time.Millisecond))
	n, err := retry.DoWith(context.Background(), api, func(context.Context) (int, error) { return 42, nil })
	fmt.Println(n, err)
	// Output: 42 <nil>
}

func ExamplePolicy_Run() {
	api := retry.New(retry.Backoff(time.Millisecond, time.Millisecond))
	calls := 0
	err := api.Run(context.Background(), func(context.Context) error {
		calls++
		if calls < 3 {
			return errors.New("try again")
		}
		return nil
	})
	fmt.Println(err, calls)
	// Output: <nil> 3
}

func ExamplePolicy_RunAttempt() {
	api := retry.New(retry.Backoff(time.Millisecond, time.Millisecond))
	err := api.RunAttempt(context.Background(), func(_ context.Context, a retry.Attempt) error {
		fmt.Println("attempt", a.Number)
		if a.Number < 2 {
			return errors.New("try again")
		}
		return nil
	})
	fmt.Println(err)
	// Output:
	// attempt 1
	// attempt 2
	// <nil>
}

func ExamplePolicy_Explain() {
	api := retry.New(retry.Attempts(3), retry.Breaker(retry.ConsecutiveFailures(5)))
	fmt.Println(api.Explain() != "")
	// Output: true
}

func ExamplePermanent() {
	api := retry.New(retry.Backoff(time.Millisecond, time.Millisecond))
	calls := 0
	err := api.Run(context.Background(), func(context.Context) error {
		calls++
		return retry.Permanent(errors.New("invalid argument"))
	})
	fmt.Println(calls, err != nil)
	// Output: 1 true
}

func ExampleAfter() {
	api := retry.New(retry.Backoff(time.Millisecond, time.Millisecond))
	calls := 0
	start := time.Now()
	err := api.Run(context.Background(), func(context.Context) error {
		calls++
		if calls == 1 {
			return retry.After(errors.New("429 Too Many Requests"), 20*time.Millisecond)
		}
		return nil
	})
	fmt.Println(err, time.Since(start) >= 20*time.Millisecond)
	// Output: <nil> true
}

func ExampleIf() {
	errNotFound := errors.New("not found")
	api := retry.New(retry.Backoff(time.Millisecond, time.Millisecond),
		retry.If(func(err error) bool { return !errors.Is(err, errNotFound) }))
	calls := 0
	_ = api.Run(context.Background(), func(context.Context) error { calls++; return errNotFound })
	fmt.Println(calls)
	// Output: 1
}

func ExampleExhausted() {
	api := retry.New(retry.Attempts(2), retry.Backoff(time.Millisecond, time.Millisecond))
	err := api.Run(context.Background(), func(context.Context) error { return errors.New("down") })
	if x, ok := errors.AsType[*retry.Exhausted](err); ok {
		fmt.Println(x.Attempts(), x.Last())
	}
	// Output: 2 down
}

func ExampleBudget() {
	api := retry.New(retry.Budget(0.2)) // retries are limited to about 20% of calls
	fmt.Println(api.Run(context.Background(), func(context.Context) error { return nil }))
	// Output: <nil>
}

func ExampleHedge() {
	api := retry.New(retry.Idempotent(), retry.Hedge(50*time.Millisecond))
	v, err := retry.DoWith(context.Background(), api, func(context.Context) (string, error) { return "fast", nil })
	fmt.Println(v, err)
	// Output: fast <nil>
}

func ExampleBreaker() {
	api := retry.New(retry.Breaker(retry.ConsecutiveFailures(2), retry.OpenFor(time.Minute)),
		retry.Backoff(time.Millisecond, time.Millisecond))
	err := api.Run(context.Background(), func(context.Context) error { return errors.New("down") })
	fmt.Println(errors.Is(err, retry.ErrOpen))
	// Output: true
}

func ExampleBulkhead() {
	api := retry.New(retry.Bulkhead(2))
	fmt.Println(api.Run(context.Background(), func(context.Context) error { return nil }))
	// Output: <nil>
}

func ExampleOnRetry() {
	api := retry.New(
		retry.Backoff(time.Millisecond, time.Millisecond),
		retry.OnRetry(func(e retry.Event) { fmt.Println("retry after attempt", e.Attempt, "because", e.Err) }),
	)
	calls := 0
	_ = api.Run(context.Background(), func(context.Context) error {
		calls++
		if calls == 1 {
			return errors.New("timeout")
		}
		return nil
	})
	// Output: retry after attempt 1 because timeout
}

func ExampleSlog() {
	api := retry.New(retry.Name("billing"), retry.Slog(slog.New(slog.NewTextHandler(os.Stderr, nil))))
	fmt.Println(api.Run(context.Background(), func(context.Context) error { return nil }))
	// Output: <nil>
}

func ExampleObserve() {
	api := retry.New(retry.Observe(func(_ context.Context, e retry.Event) {
		if e.Kind == "gave_up" {
			fmt.Println("gave up:", e.Err != nil)
		}
	}), retry.Attempts(1))
	_ = api.Run(context.Background(), func(context.Context) error { return errors.New("down") })
	// Output: gave up: true
}

func ExampleTimeout() {
	api := retry.New(retry.Timeout(10*time.Millisecond), retry.Backoff(time.Millisecond, time.Millisecond))
	calls := 0
	err := api.Run(context.Background(), func(ctx context.Context) error {
		calls++
		if calls == 1 {
			<-ctx.Done() // the first attempt is too slow
			return ctx.Err()
		}
		return nil
	})
	fmt.Println(err, calls)
	// Output: <nil> 2
}

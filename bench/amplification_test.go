package bench

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cenkalti/backoff/v5"
	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/budget"
	"github.com/failsafe-go/failsafe-go/circuitbreaker"
	"github.com/failsafe-go/failsafe-go/retrypolicy"
	"github.com/sony/gobreaker/v2"

	"github.com/tx0tx/retry/pkg/retry"
)

// Retry amplification: a dependency is down (every attempt fails) and callers keep arriving. Each library is
// configured for 3 attempts with an exponential backoff of 100ms to 1s with jitter, and, where it has one, a
// breaker that trips at a failure rate of 50% over at least 20 calls and stays open for 10s. The test counts the
// calls that reach the dependency. The clock is fake (synctest), so the backoffs cost nothing and the run is
// the same on every machine; only goroutine scheduling varies, which moves the budgeted counts by a few.

const (
	callers     = 1000
	maxAttempts = 3
	baseDelay   = 100 * time.Millisecond
	maxDelay    = time.Second
)

// caller runs one call of the operation under a library's policy.
type caller func(ctx context.Context, op func() error) error

type outageCase struct {
	name string
	// unbounded: nothing in the configuration limits retries, so every call must use all its attempts.
	unbounded bool
	build     func() caller
}

func outageCases() []outageCase {
	return []outageCase{
		{"retry only: tx0tx (default budget)", false, func() caller {
			p := retry.New(retry.Attempts(maxAttempts), retry.Backoff(baseDelay, maxDelay))
			return func(ctx context.Context, op func() error) error {
				return p.Run(ctx, func(context.Context) error { return op() })
			}
		}},
		{"retry only: tx0tx (NoBudget)", true, func() caller {
			p := retry.New(retry.Attempts(maxAttempts), retry.Backoff(baseDelay, maxDelay), retry.NoBudget())
			return func(ctx context.Context, op func() error) error {
				return p.Run(ctx, func(context.Context) error { return op() })
			}
		}},
		{"retry only: backoff", true, func() caller {
			return func(ctx context.Context, op func() error) error {
				eb := backoff.NewExponentialBackOff()
				eb.InitialInterval, eb.MaxInterval = baseDelay, maxDelay
				_, err := backoff.Retry(ctx, func() (struct{}, error) { return struct{}{}, op() },
					backoff.WithBackOff(eb), backoff.WithMaxTries(maxAttempts))
				return err
			}
		}},
		{"retry only: failsafe", true, func() caller {
			rp := retrypolicy.NewBuilder[struct{}]().WithMaxAttempts(maxAttempts).
				WithBackoff(baseDelay, maxDelay).WithJitterFactor(0.5).Build()
			ex := failsafe.With(rp)
			return func(ctx context.Context, op func() error) error { return ex.WithContext(ctx).Run(op) }
		}},
		{"retry only: failsafe (budget 10%)", false, func() caller {
			rp := retrypolicy.NewBuilder[struct{}]().WithMaxAttempts(maxAttempts).
				WithBackoff(baseDelay, maxDelay).WithJitterFactor(0.5).
				WithBudget(budget.NewBuilder().WithMaxRate(0.1).WithMinConcurrency(10).Build()).Build()
			ex := failsafe.With(rp)
			return func(ctx context.Context, op func() error) error { return ex.WithContext(ctx).Run(op) }
		}},
		{"retry + breaker: tx0tx", false, func() caller {
			p := retry.New(retry.Attempts(maxAttempts), retry.Backoff(baseDelay, maxDelay),
				retry.Breaker(retry.FailureRate(0.5, 20), retry.OpenFor(10*time.Second)))
			return func(ctx context.Context, op func() error) error {
				return p.Run(ctx, func(context.Context) error { return op() })
			}
		}},
		{"retry + breaker: backoff + gobreaker", false, func() caller {
			cb := gobreaker.NewCircuitBreaker[struct{}](gobreaker.Settings{
				Timeout: 10 * time.Second,
				ReadyToTrip: func(c gobreaker.Counts) bool {
					return c.Requests >= 20 && float64(c.TotalFailures)/float64(c.Requests) >= 0.5
				},
			})
			return func(ctx context.Context, op func() error) error {
				eb := backoff.NewExponentialBackOff()
				eb.InitialInterval, eb.MaxInterval = baseDelay, maxDelay
				_, err := backoff.Retry(ctx, func() (struct{}, error) {
					_, err := cb.Execute(func() (struct{}, error) { return struct{}{}, op() })
					if errors.Is(err, gobreaker.ErrOpenState) {
						err = backoff.Permanent(err)
					}
					return struct{}{}, err
				}, backoff.WithBackOff(eb), backoff.WithMaxTries(maxAttempts))
				return err
			}
		}},
		{"retry + breaker: failsafe", false, func() caller {
			cb := circuitbreaker.NewBuilder[struct{}]().
				WithFailureRateThreshold(0.5, 20, 10*time.Second).WithDelay(10 * time.Second).Build()
			rp := retrypolicy.NewBuilder[struct{}]().WithMaxAttempts(maxAttempts).
				WithBackoff(baseDelay, maxDelay).WithJitterFactor(0.5).AbortOnErrors(circuitbreaker.ErrOpen).Build()
			ex := failsafe.With(rp, cb)
			return func(ctx context.Context, op func() error) error { return ex.WithContext(ctx).Run(op) }
		}},
	}
}

// outage sends callers calls at a dependency that always fails, either all at once (spread 0) or evenly over
// spread, each attempt failing after latency, and returns how many attempts reached it.
func outage(t *testing.T, c outageCase, spread, latency time.Duration) int64 {
	t.Helper()
	var attempts atomic.Int64
	synctest.Test(t, func(t *testing.T) {
		call := c.build()
		op := func() error {
			attempts.Add(1)
			if latency > 0 {
				<-time.After(latency)
			}
			return errBoom
		}
		var wg sync.WaitGroup
		for i := range callers {
			wg.Go(func() {
				if spread > 0 {
					<-time.After(spread * time.Duration(i) / callers)
				}
				if err := call(context.Background(), op); err == nil {
					t.Error("a call succeeded during the outage")
				}
			})
		}
		wg.Wait()
	})
	return attempts.Load()
}

func TestRetryAmplificationDuringOutage(t *testing.T) {
	modes := []struct {
		name            string
		spread, latency time.Duration
	}{
		{"burst (all at t=0), attempts fail at once", 0, 0},
		{"spread (evenly over 1s), attempts fail at once", time.Second, 0},
		{"burst (all at t=0), attempts fail after 50ms (timeouts)", 0, 50 * time.Millisecond},
		{"spread (evenly over 1s), attempts fail after 50ms (timeouts)", time.Second, 50 * time.Millisecond},
	}
	var table strings.Builder
	for _, m := range modes {
		fmt.Fprintf(&table, "\n%s: %d callers, up to %d attempts each\n", m.name, callers, maxAttempts)
		for _, c := range outageCases() {
			n := outage(t, c, m.spread, m.latency)
			fmt.Fprintf(&table, "  %-40s %5d attempts  x%.2f\n", c.name, n, float64(n)/callers)
			if c.unbounded && n != callers*maxAttempts {
				t.Errorf("%s: %d attempts, want %d", c.name, n, callers*maxAttempts)
			}
			// 10% of the calls plus a burst of 10 may retry; each retry is one more attempt. Scheduling moves it a little.
			if c.name == "retry only: tx0tx (default budget)" && n > callers+callers/10+10+50 {
				t.Errorf("%s: %d attempts, want about %d at most", c.name, n, callers+callers/10+10)
			}
			if strings.HasPrefix(c.name, "retry + breaker: tx0tx") && n > callers {
				t.Errorf("%s: %d attempts; the breaker should keep it to the first attempt of each caller at most", c.name, n)
			}
		}
	}
	t.Log(table.String())
}

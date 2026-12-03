package bench

import (
	"context"
	"errors"
	"time"

	"github.com/cenkalti/backoff/v5"
	"github.com/failsafe-go/failsafe-go"
	"github.com/failsafe-go/failsafe-go/circuitbreaker"
	"github.com/failsafe-go/failsafe-go/retrypolicy"
	"github.com/sony/gobreaker/v2"

	"github.com/tx0tx/retry/pkg/retry"
)

// getFunc is the call being protected. fetchFunc is the same call for a server that may say how long to wait.
type (
	getFunc   func(ctx context.Context) (string, error)
	fetchFunc func(ctx context.Context) (body string, retryAfter time.Duration, err error)
)

// 1. Zero-config retry.

func ZeroConfigRetry(ctx context.Context, get getFunc) (string, error) {
	return retry.Do(ctx, get)
}

func ZeroConfigBackoff(ctx context.Context, get getFunc) (string, error) {
	return backoff.Retry(ctx, func() (string, error) { return get(ctx) })
}

func ZeroConfigFailsafe(ctx context.Context, get getFunc) (string, error) {
	return failsafe.With(retrypolicy.NewWithDefaults[string]()).WithContext(ctx).Get(func() (string, error) { return get(ctx) })
}

// 2. Retry plus circuit breaker.

var apiRetry = retry.New(retry.Attempts(3), retry.Breaker())

func BreakerRetry(ctx context.Context, get getFunc) (string, error) {
	return retry.DoWith(ctx, apiRetry, get)
}

var apiGobreaker = gobreaker.NewCircuitBreaker[string](gobreaker.Settings{
	ReadyToTrip: func(c gobreaker.Counts) bool {
		return c.Requests >= 20 && float64(c.TotalFailures)/float64(c.Requests) >= 0.5
	},
})

func BreakerBackoff(ctx context.Context, get getFunc) (string, error) {
	return backoff.Retry(ctx, func() (string, error) {
		body, err := apiGobreaker.Execute(func() (string, error) { return get(ctx) })
		if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
			err = backoff.Permanent(err) // otherwise an open breaker is retried
		}
		return body, err
	}, backoff.WithMaxTries(3))
}

var (
	apiFailsafeBreaker = circuitbreaker.NewBuilder[string]().WithFailureRateThreshold(0.5, 20, 10*time.Second).Build()
	apiFailsafeRetry   = retrypolicy.NewBuilder[string]().WithMaxAttempts(3).AbortOnErrors(circuitbreaker.ErrOpen).Build()
)

func BreakerFailsafe(ctx context.Context, get getFunc) (string, error) {
	return failsafe.With(apiFailsafeRetry, apiFailsafeBreaker).WithContext(ctx).Get(func() (string, error) { return get(ctx) })
}

// 3. Honoring the server's Retry-After.

func RetryAfterRetry(ctx context.Context, fetch fetchFunc) (string, error) {
	return retry.Do(ctx, func(ctx context.Context) (string, error) {
		body, wait, err := fetch(ctx)
		if err != nil && wait > 0 {
			err = retry.After(err, wait)
		}
		return body, err
	})
}

func RetryAfterBackoff(ctx context.Context, fetch fetchFunc) (string, error) {
	return backoff.Retry(ctx, func() (string, error) {
		body, wait, err := fetch(ctx)
		if err != nil && wait > 0 {
			err = &backoff.RetryAfterError{Duration: wait} // replaces err: the cause is lost
		}
		return body, err
	}, backoff.WithMaxTries(3))
}

type hintedError struct {
	error
	wait time.Duration
}

func (e *hintedError) Unwrap() error { return e.error }

var retryAfterFailsafe = retrypolicy.NewBuilder[string]().
	WithMaxAttempts(3).
	WithBackoff(100*time.Millisecond, 10*time.Second).
	WithDelayFunc(func(e failsafe.ExecutionAttempt[string]) time.Duration {
		if h, ok := errors.AsType[*hintedError](e.LastError()); ok {
			return h.wait
		}
		return -1 // no hint: use the backoff
	}).Build()

func RetryAfterFailsafe(ctx context.Context, fetch fetchFunc) (string, error) {
	return failsafe.With(retryAfterFailsafe).WithContext(ctx).Get(func() (string, error) {
		body, wait, err := fetch(ctx)
		if err != nil && wait > 0 {
			err = &hintedError{err, wait}
		}
		return body, err
	})
}

// 4. Telling "gave up" from the last error.

func GaveUpRetry(ctx context.Context, get getFunc) (gaveUp bool, attempts int, last error) {
	_, err := retry.Do(ctx, get)
	if x, ok := errors.AsType[*retry.Exhausted](err); ok {
		return true, x.Attempts(), x.Last()
	}
	return false, 1, err
}

func GaveUpBackoff(ctx context.Context, get getFunc) (gaveUp bool, attempts int, last error) {
	const maxTries = 3
	n := 0 // the error says nothing about retrying: count the calls yourself
	_, err := backoff.Retry(ctx, func() (string, error) { n++; return get(ctx) }, backoff.WithMaxTries(maxTries))
	return err != nil && n == maxTries, n, err
}

func GaveUpFailsafe(ctx context.Context, get getFunc) (gaveUp bool, attempts int, last error) {
	rp := retrypolicy.NewBuilder[string]().WithMaxAttempts(3).
		OnRetriesExceeded(func(e failsafe.ExecutionEvent[string]) { attempts = e.Attempts() }).Build()
	_, err := failsafe.With(rp).WithContext(ctx).Get(func() (string, error) { return get(ctx) })
	if x := retrypolicy.AsExceededError(err); x != nil {
		return true, attempts, x.LastError
	}
	return false, 1, err
}

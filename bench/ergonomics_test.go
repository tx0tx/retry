package bench

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// The snippets in ergonomics.go are what README.md shows, so check that they do what the README says.

func TestRetryAfterIsHonored(t *testing.T) {
	const hint = 5 * time.Second
	impls := map[string]func(context.Context, fetchFunc) (string, error){
		"tx0tx": RetryAfterRetry, "backoff": RetryAfterBackoff, "failsafe": RetryAfterFailsafe,
	}
	for name, run := range impls {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				start := time.Now()
				body, err := run(context.Background(), func(context.Context) (string, time.Duration, error) {
					calls++
					if calls == 1 {
						return "", hint, errBoom
					}
					return "ok", 0, nil
				})
				if err != nil || body != "ok" || calls != 2 {
					t.Fatalf("got %q, %v after %d calls", body, err, calls)
				}
				if waited := time.Since(start); waited < hint {
					t.Fatalf("waited %v, the server asked for %v", waited, hint)
				}
			})
		})
	}
}

func TestGaveUpIsDistinguishable(t *testing.T) {
	impls := map[string]func(context.Context, getFunc) (bool, int, error){
		"tx0tx": GaveUpRetry, "backoff": GaveUpBackoff, "failsafe": GaveUpFailsafe,
	}
	for name, run := range impls {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gaveUp, attempts, last := run(context.Background(), func(context.Context) (string, error) { return "", errBoom })
				if !gaveUp || attempts != 3 || !errors.Is(last, errBoom) {
					t.Fatalf("got gaveUp=%v attempts=%d last=%v", gaveUp, attempts, last)
				}
			})
		})
	}
}

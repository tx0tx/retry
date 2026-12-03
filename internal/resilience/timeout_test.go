package resilience_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
)

func TestAttemptTimeoutEndsTheAttemptWithItsOwnCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st, err := resilience.AttemptTimeout(50 * time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		p, err := resilience.New(st)
		if err != nil {
			t.Fatal(err)
		}
		var cause error
		err = p.Run(t.Context(), func(ctx context.Context) error {
			<-ctx.Done()
			cause = context.Cause(ctx)
			return ctx.Err()
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("err = %v, want the attempt's deadline error", err)
		}
		if !errors.Is(cause, failure.ErrAttemptTimeout) {
			t.Errorf("cause = %v, want failure.ErrAttemptTimeout", cause)
		}
		if t.Context().Err() != nil {
			t.Error("the caller's context must stay live")
		}
	})
}

func TestAttemptTimeoutRejectsANonPositiveDuration(t *testing.T) {
	for _, d := range []time.Duration{0, -time.Second} {
		if _, err := resilience.AttemptTimeout(d); err == nil {
			t.Errorf("AttemptTimeout(%v) = nil error, want one", d)
		}
	}
}

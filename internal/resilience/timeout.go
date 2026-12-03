package resilience

import (
	"context"
	"fmt"
	"time"

	"github.com/tx0tx/retry/internal/failure"
)

type attemptTimeout struct{ d time.Duration }

// AttemptTimeout is the per-attempt timeout stage: each call to the next stage gets a context that ends after
// d with the cause failure.ErrAttemptTimeout, which tells the classifier and a breaker inside it that the
// attempt, not the caller, ran out of time. It must sit inside every stage that starts more than one attempt;
// New refuses a pipeline where it does not. It returns an error unless d is positive.
func AttemptTimeout(d time.Duration) (Stage, error) {
	if d <= 0 {
		return nil, invalid("attempt timeout must be positive, got %v", d)
	}
	return attemptTimeout{d: d}, nil
}

// Describe implements Stage.
func (t attemptTimeout) Describe() Description {
	return Description{Kind: kindAttemptTimeout, Multiplier: 1, Text: fmt.Sprintf("each attempt gets %v", t.d)}
}

// Wrap implements Stage.
func (t attemptTimeout) Wrap(next Op) Op {
	return func(ctx context.Context, a Attempt) error {
		ctx, cancel := context.WithTimeoutCause(ctx, t.d, failure.ErrAttemptTimeout)
		defer cancel()
		return next(ctx, a)
	}
}

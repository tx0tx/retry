package retry

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"time"

	"github.com/tx0tx/retry/internal/breaker"
	"github.com/tx0tx/retry/internal/bulkhead"
	"github.com/tx0tx/retry/internal/failure"
)

// ErrOpen is the error of a call that an open circuit breaker rejected without running the operation. It is
// not retried: a rejection is the breaker doing its job. Match it with errors.Is.
//
// When the breaker rejects the first attempt, Run and Do return ErrOpen itself, not an Exhausted: no attempt
// ran, so there is no history to report, and the rejection allocates nothing. When it rejects a later attempt,
// the call returns an Exhausted whose last error is ErrOpen, as for any other failure.
var ErrOpen = breaker.ErrOpen

// ErrFull is the error of a call that a full bulkhead shed without running the operation. It is not retried.
// Match it with errors.Is.
var ErrFull = bulkhead.ErrFull

// ErrBudget is the reason a retry was not made because the retry budget was spent. The error that Do and Run
// return then wraps both ErrBudget and the last error of the operation. Match it with errors.Is.
var ErrBudget = errors.New("retry budget denied the retry")

// The other reasons the retry stage stops. They show in the text of an Exhausted error.
var (
	errMaxAttempts  = errors.New("max attempts reached")
	errMaxElapsed   = errors.New("max elapsed time reached")
	errDeadline     = errors.New("no time left before the context deadline")
	errCanceled     = errors.New("context canceled")
	errPermanent    = errors.New("error is permanent")
	errUnclassified = errors.New("error is not known to be retryable")
	errHintTooLong  = errors.New("server asked for a wait above the limit")
)

// Permanent marks err as not worth retrying: the retry stops at once and returns it. It returns nil for a
// nil error, and errors.Is and errors.As still see through the mark.
func Permanent(err error) error { return failure.Permanent(err) }

// After marks err as worth retrying but not before d has passed, for example the Retry-After of an HTTP
// response. The wait is the larger of d and the backoff. A server asking for more than 30 seconds stops the
// retry instead. It returns nil for a nil error.
func After(err error, d time.Duration) error { return failure.Throttled(err, d) }

// historySize is how many attempt errors an Exhausted keeps, newest last.
const historySize = 5

// Exhausted is what Do and Run return when the retry stops without success: the attempts ran out, the error
// was permanent, the budget was spent, or the context ended. It keeps the final error and up to four earlier
// ones in a fixed array, so building it costs one allocation, and only on failure.
//
//	if x, ok := errors.AsType[*retry.Exhausted](err); ok { ... x.Attempts() ... x.Last() ... }
//
// errors.Is and errors.As see the final error and the reason: ErrBudget for a spent budget, and
// context.Canceled or context.DeadlineExceeded when the caller's context ended.
type Exhausted struct { //nolint:errname // the name is the public API; Exhausted reads better than ExhaustedError
	reason   error
	attempts int
	elapsed  time.Duration

	errs  [historySize]error
	n     int   // attempt errors recorded; errs is a ring
	cause error // the context's cause when no attempt ran
}

func (e *Exhausted) record(err error) {
	e.errs[e.n%historySize] = err
	e.n++
}

// Attempts is the number of times the operation was called.
func (e *Exhausted) Attempts() int { return e.attempts }

// Last is the error of the final attempt, or the context's cause when the context ended before any attempt.
func (e *Exhausted) Last() error {
	if e.n == 0 {
		return e.cause
	}
	return e.errs[(e.n-1)%historySize]
}

// Error implements error.
func (e *Exhausted) Error() string {
	if last := e.Last(); last != nil {
		return fmt.Sprintf("retry: %v after %d attempts over %v: %v", e.reason, e.attempts, e.elapsed, last)
	}
	return fmt.Sprintf("retry: %v after %d attempts over %v", e.reason, e.attempts, e.elapsed)
}

// Unwrap returns the reason and the final error.
func (e *Exhausted) Unwrap() []error {
	if last := e.Last(); last != nil {
		return []error{e.reason, last}
	}
	return []error{e.reason}
}

// Is lets errors.Is(err, context.DeadlineExceeded) and context.Canceled answer for the context reasons even
// when the final attempt error is something else.
func (e *Exhausted) Is(target error) bool {
	switch target {
	case context.DeadlineExceeded:
		return errors.Is(e.reason, errDeadline)
	case context.Canceled:
		return errors.Is(e.reason, errCanceled)
	}
	return false
}

// History yields the kept attempt errors with their 1-based attempt numbers, oldest first. At most the last
// five attempts are kept.
func (e *Exhausted) History() iter.Seq2[int, error] {
	return func(yield func(int, error) bool) {
		for i := max(0, e.n-historySize); i < e.n; i++ {
			if !yield(i+1, e.errs[i%historySize]) {
				return
			}
		}
	}
}

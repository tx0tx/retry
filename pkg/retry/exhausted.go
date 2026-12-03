package retry

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"time"
)

// The reasons a retry stage stops. Each is the Reason of an Exhausted error and is matched with errors.Is.
var (
	ErrMaxAttempts  = errors.New("max attempts reached")
	ErrMaxElapsed   = errors.New("max elapsed time reached")
	ErrDeadline     = errors.New("no time left before the context deadline")
	ErrCanceled     = errors.New("context canceled")
	ErrPermanent    = errors.New("error is permanent")
	ErrUnclassified = errors.New("error is not known to be retryable")
	ErrBudgetDenied = errors.New("retry budget denied the retry")
	ErrHintTooLong  = errors.New("server asked for a wait above the limit")
)

// historySize is how many attempt errors an Exhausted keeps, newest last.
const historySize = 5

// Exhausted is what a retry stage returns when it stops without success. It keeps the final error and up to
// four earlier ones in a fixed array, so building it costs one allocation, and only on failure.
//
//	if x, ok := errors.AsType[*retry.Exhausted](err); ok { ... x.Reason ... x.History() ... }
//
// errors.Is works for the Reason (for example ErrBudgetDenied) and for every kept error.
type Exhausted struct { //nolint:errname // the name is the public API; Exhausted reads better than ExhaustedError
	Reason   error         // one of the Err values of this package
	Attempts int           // attempts made
	Elapsed  time.Duration // time from the first attempt to giving up

	errs  [historySize]error
	n     int   // attempt errors recorded; errs is a ring
	cause error // the context's cause when no attempt ran
}

func (e *Exhausted) record(err error) {
	e.errs[e.n%historySize] = err
	e.n++
}

func (e *Exhausted) last() error {
	if e.n == 0 {
		return e.cause
	}
	return e.errs[(e.n-1)%historySize]
}

// Error implements error.
func (e *Exhausted) Error() string {
	if last := e.last(); last != nil {
		return fmt.Sprintf("retry: %v after %d attempts over %v: %v", e.Reason, e.Attempts, e.Elapsed, last)
	}
	return fmt.Sprintf("retry: %v after %d attempts over %v", e.Reason, e.Attempts, e.Elapsed)
}

// Unwrap returns the Reason and the final error.
func (e *Exhausted) Unwrap() []error {
	if last := e.last(); last != nil {
		return []error{e.Reason, last}
	}
	return []error{e.Reason}
}

// Is lets errors.Is(err, context.DeadlineExceeded) and context.Canceled answer for the context reasons even
// when the final attempt error is something else.
func (e *Exhausted) Is(target error) bool {
	switch target {
	case context.DeadlineExceeded:
		return errors.Is(e.Reason, ErrDeadline)
	case context.Canceled:
		return errors.Is(e.Reason, ErrCanceled)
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

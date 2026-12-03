// Package failure is the error vocabulary shared by the resilience stages: what class a failure is and how
// long the server asked the caller to wait.
//
// Any error type can opt in without importing this package by implementing RetryAdvice, in the style of the
// standard library's optional Timeout and Temporary methods.
package failure

import (
	"context"
	"errors"
	"io"
	"net"
	"syscall"
	"time"
)

// Class says whether and how a failed attempt may be repeated.
type Class uint8

// The zero value, ClassUnknown, means nobody classified the error; the retry stage treats it as stop.
const (
	ClassUnknown   Class = iota // no opinion
	ClassTransient              // repeating may succeed
	ClassThrottled              // the server is shedding load; repeat after Advice.After
	ClassPermanent              // repeating cannot help
)

func (c Class) String() string {
	switch c {
	case ClassUnknown:
		return "unknown"
	case ClassTransient:
		return "transient"
	case ClassThrottled:
		return "throttled"
	case ClassPermanent:
		return "permanent"
	}
	return "invalid"
}

// Advice is a classification plus an optional server-provided delay.
type Advice struct {
	Class Class
	After time.Duration // server-provided delay; zero if none
	Exact bool          // true: wait exactly After (gRPC pushback); false: at least After (Retry-After)
	// Benign marks a failure that is no evidence of an unhealthy backend (see NotReady); a circuit breaker
	// should not count it.
	Benign bool
}

// Adviser is implemented by errors that know how to be retried.
type Adviser interface {
	error
	RetryAdvice() Advice
}

// Classifier maps an error to advice. It must be safe for concurrent use and must not block.
type Classifier func(err error) Advice

// ErrAttemptTimeout is the context cause a per-attempt timeout sets. An error carrying it is transient when the
// caller's own context is still live.
var ErrAttemptTimeout = errors.New("attempt timeout")

// Default classifies err in order: an Adviser decides; context.Canceled is permanent (the caller gave up);
// ErrAttemptTimeout is transient; any other context.DeadlineExceeded is permanent; network timeouts, connection
// resets and unexpected EOF are transient; everything else is unknown. A nil error is unknown, not a failure.
func Default(err error) Advice {
	if err == nil {
		return Advice{}
	}
	if a, ok := errors.AsType[Adviser](err); ok {
		return a.RetryAdvice()
	}
	switch {
	case errors.Is(err, context.Canceled):
		return Advice{Class: ClassPermanent}
	case errors.Is(err, ErrAttemptTimeout):
		return Advice{Class: ClassTransient}
	case errors.Is(err, context.DeadlineExceeded):
		return Advice{Class: ClassPermanent}
	}
	if ne, ok := errors.AsType[net.Error](err); ok && ne.Timeout() {
		return Advice{Class: ClassTransient}
	}
	if isConnectionFailure(err) {
		return Advice{Class: ClassTransient}
	}
	return Advice{}
}

func isConnectionFailure(err error) bool {
	return errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.EPIPE)
}

// FromPredicate ports a "retry if" predicate: errors it accepts are transient, the rest are permanent.
// Errors that carry their own advice keep it.
func FromPredicate(retryable func(error) bool) Classifier {
	return func(err error) Advice {
		if err == nil {
			return Advice{}
		}
		if a, ok := errors.AsType[Adviser](err); ok {
			return a.RetryAdvice()
		}
		if retryable(err) {
			return Advice{Class: ClassTransient}
		}
		return Advice{Class: ClassPermanent}
	}
}

type advised struct {
	err error
	adv Advice
}

func (a *advised) Error() string       { return a.err.Error() }
func (a *advised) Unwrap() error       { return a.err }
func (a *advised) RetryAdvice() Advice { return a.adv }

func wrap(err error, adv Advice) error {
	if err == nil {
		return nil
	}
	return &advised{err: err, adv: adv}
}

// Permanent marks err as not worth repeating. It returns nil for a nil error.
func Permanent(err error) error { return wrap(err, Advice{Class: ClassPermanent}) }

// Transient marks err as worth repeating. It returns nil for a nil error.
func Transient(err error) error { return wrap(err, Advice{Class: ClassTransient}) }

// Throttled marks err as a load-shedding response and asks for a wait of at least after. A non-positive after
// means no hint. It returns nil for a nil error.
func Throttled(err error, after time.Duration) error {
	return wrap(err, Advice{Class: ClassThrottled, After: max(after, 0)})
}

// NotReady marks err as "not yet": transient, to be repeated, and Benign (not evidence that the backend is unhealthy).
// It is how a result that is not ready is turned into a retry without inspecting values in the stages.
func NotReady(err error) error { return wrap(err, Advice{Class: ClassTransient, Benign: true}) }

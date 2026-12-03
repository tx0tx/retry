// Package bulkhead is the concurrency limiter stage with load shedding. It caps how many calls run at once
// through a dependency, so one slow dependency cannot take every goroutine of the caller with it.
//
// Up to limit calls run at once. With WithQueue, up to that many more wait their turn in first-in first-out
// order; a call that finds both the limit and the queue full is shed at once with ErrFull, without waiting.
// WithMaxWait bounds how long a queued call waits before it is shed too. A queued call also stops waiting
// when its context ends and returns the context's cause. Waiting costs no goroutine beyond the caller's own.
//
// ErrFull advises failure.ClassPermanent: this layer is saturated, and retrying here makes it worse. A retry
// stage outside the bulkhead therefore stops on it; an outer layer that wants to try again later can override
// that with its own classifier.
package bulkhead

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
)

const (
	maxLimit = 1 << 30
	maxQueue = 1 << 20
)

// ErrInvalid is wrapped by every configuration error from this package.
var ErrInvalid = errors.New("bulkhead: invalid configuration")

// ErrFull is returned without calling the operation when the bulkhead sheds a call. It advises
// failure.ClassPermanent.
var ErrFull error = &fullError{}

type fullError struct{}

func (*fullError) Error() string { return "bulkhead is full" }

// RetryAdvice implements failure.Adviser.
func (*fullError) RetryAdvice() failure.Advice { return failure.Advice{Class: failure.ClassPermanent} }

// Stage is the bulkhead. It is safe for concurrent use; its slots are shared by every call.
type Stage struct {
	name    string
	limit   int
	queue   int
	maxWait time.Duration

	mu         sync.Mutex
	m          machine
	head, tail *waiter // FIFO of queued calls, oldest first
}

// waiter is a queued call. It is allocated only when a call has to wait.
type waiter struct {
	ready      chan struct{}
	granted    bool // a released slot was handed over; guarded by Stage.mu
	prev, next *waiter
}

// Option configures a Stage.
type Option func(*Stage)

// WithName names the stage in events. The default is "bulkhead".
func WithName(name string) Option { return func(s *Stage) { s.name = name } }

// WithQueue lets up to n calls wait for a slot when the limit is reached. The default is 0: shed at once.
func WithQueue(n int) Option { return func(s *Stage) { s.queue = n } }

// WithMaxWait sheds a queued call that has waited d without getting a slot. It requires a queue. The default is
// no limit besides the call's context.
func WithMaxWait(d time.Duration) Option { return func(s *Stage) { s.maxWait = d } }

// New builds a bulkhead that runs at most limit calls at once. It returns an error for invalid configuration
// and never clamps silently.
func New(limit int, opts ...Option) (*Stage, error) {
	s := &Stage{name: "bulkhead", limit: limit}
	for _, o := range opts {
		o(s)
	}
	switch {
	case s.limit < 1 || s.limit > maxLimit:
		return nil, fmt.Errorf("%w: limit must be in [1, %d], got %d", ErrInvalid, maxLimit, s.limit)
	case s.queue < 0 || s.queue > maxQueue:
		return nil, fmt.Errorf("%w: queue must be in [0, %d], got %d", ErrInvalid, maxQueue, s.queue)
	case s.maxWait < 0:
		return nil, fmt.Errorf("%w: max wait must not be negative, got %v", ErrInvalid, s.maxWait)
	case s.maxWait > 0 && s.queue == 0:
		return nil, fmt.Errorf("%w: max wait needs a queue", ErrInvalid)
	}
	s.m = machine{limit: s.limit, queue: s.queue}
	return s, nil
}

// Must returns s, or panics if err is not nil. It is meant for package-level variables.
func Must(s *Stage, err error) *Stage {
	if err != nil {
		panic(err)
	}
	return s
}

// Stats reports how many calls are running and how many are queued, in that order.
func (s *Stage) Stats() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m.inflight, s.m.waiting
}

// Describe implements resilience.Stage.
func (s *Stage) Describe() resilience.Description {
	text := fmt.Sprintf("at most %d concurrent calls", s.limit)
	switch {
	case s.queue == 0:
		text += ", sheds the rest"
	case s.maxWait > 0:
		text += fmt.Sprintf(", queue of %d with a %v wait limit, sheds the rest", s.queue, s.maxWait)
	default:
		text += fmt.Sprintf(", queue of %d, sheds the rest", s.queue)
	}
	return resilience.Description{Kind: "bulkhead", Multiplier: 1, Text: text}
}

// Wrap implements resilience.Stage.
func (s *Stage) Wrap(next resilience.Op) resilience.Op {
	return func(ctx context.Context, a resilience.Attempt) error {
		if err := ctx.Err(); err != nil {
			return context.Cause(ctx)
		}
		if err := s.acquire(ctx, a); err != nil {
			return err
		}
		defer s.release()
		return next(ctx, a)
	}
}

func (s *Stage) acquire(ctx context.Context, a resilience.Attempt) error {
	s.mu.Lock()
	switch s.m.step(evAcquire) {
	case actRun:
		s.mu.Unlock()
		return nil
	case actWait:
		w := &waiter{ready: make(chan struct{})}
		s.push(w)
		s.mu.Unlock()
		return s.wait(ctx, a, w)
	case actNone, actShed, actHandoff, actFree: // acquiring only ever yields run, wait or shed
	}
	s.mu.Unlock()
	s.shed(ctx, a)
	return ErrFull
}

func (s *Stage) shed(ctx context.Context, a resilience.Attempt) {
	a.Emit(ctx, resilience.Event{Kind: resilience.Rejected, Stage: s.name, Err: ErrFull})
}

// wait blocks until the queued call w is handed a slot, its context ends, or the wait limit passes.
func (s *Stage) wait(ctx context.Context, a resilience.Attempt, w *waiter) error {
	var limit <-chan time.Time
	if s.maxWait > 0 {
		t := time.NewTimer(s.maxWait)
		defer t.Stop()
		limit = t.C
	}
	var reason error
	timedOut := false
	select {
	case <-w.ready:
		return nil
	case <-ctx.Done():
		reason = context.Cause(ctx)
	case <-limit:
		reason, timedOut = ErrFull, true
	}
	s.mu.Lock()
	if w.granted {
		// A slot arrived as we gave up. Keep it if the wait limit was the reason, hand it on if the caller left.
		s.mu.Unlock()
		if timedOut {
			return nil
		}
		s.release()
		return reason
	}
	s.unlink(w)
	s.m.step(evAbandon)
	s.mu.Unlock()
	if timedOut {
		s.shed(ctx, a)
	}
	return reason
}

// release frees a slot, or passes it to the oldest queued call.
func (s *Stage) release() {
	s.mu.Lock()
	if s.m.step(evRelease) == actHandoff {
		w := s.head
		s.unlink(w)
		w.granted = true
		close(w.ready)
	}
	s.mu.Unlock()
}

func (s *Stage) push(w *waiter) {
	w.prev = s.tail
	if s.tail != nil {
		s.tail.next = w
	} else {
		s.head = w
	}
	s.tail = w
}

func (s *Stage) unlink(w *waiter) {
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		s.head = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		s.tail = w.prev
	}
	w.prev, w.next = nil, nil
}

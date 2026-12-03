package bulkhead_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tx0tx/retry/internal/bulkhead"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
	"github.com/tx0tx/retry/pkg/retry"
)

var errBoom = errors.New("boom")

func stage(t testing.TB, limit int, opts ...bulkhead.Option) *bulkhead.Stage {
	t.Helper()
	s, err := bulkhead.New(limit, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func pipeline(t testing.TB, s ...resilience.Stage) *resilience.Pipeline {
	t.Helper()
	p, err := resilience.New(s...)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func pass(context.Context) error { return nil }

type recorder struct {
	mu     sync.Mutex
	events []resilience.Event
}

func (r *recorder) Observe(_ context.Context, e resilience.Event) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

// holder runs calls that block until released, and records the order in which they got their slot.
type holder struct {
	p       *resilience.Pipeline
	release chan struct{}
	wg      sync.WaitGroup
	mu      sync.Mutex
	order   []int
	errs    map[int]error
}

func newHolder(p *resilience.Pipeline) *holder {
	return &holder{p: p, release: make(chan struct{}), errs: map[int]error{}}
}

// start launches call id in its own goroutine and waits until it is running, queued or finished.
func (h *holder) start(ctx context.Context, id int) {
	h.wg.Go(func() {
		err := h.p.Run(ctx, func(context.Context) error {
			h.mu.Lock()
			h.order = append(h.order, id)
			h.mu.Unlock()
			<-h.release
			return nil
		})
		h.mu.Lock()
		h.errs[id] = err
		h.mu.Unlock()
	})
	synctest.Wait()
}

func (h *holder) err(id int) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.errs[id]
}

func TestCallsRunUpToTheLimitAndTheRestAreShedAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := stage(t, 2)
		h := newHolder(pipeline(t, s))
		for id := range 5 {
			h.start(t.Context(), id)
		}
		for id := 2; id < 5; id++ {
			if err := h.err(id); !errors.Is(err, bulkhead.ErrFull) {
				t.Errorf("call %d: err = %v, want ErrFull immediately", id, err)
			}
		}
		if running, queued := s.Stats(); running != 2 || queued != 0 {
			t.Errorf("Stats = (%d, %d), want (2, 0)", running, queued)
		}
		close(h.release)
		h.wg.Wait()
		if running, _ := s.Stats(); running != 0 {
			t.Errorf("%d slots still held after every call finished", running)
		}
	})
}

func TestErrFullAdvisesPermanentSoARetryStageDoesNotRetryIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		adv, ok := errors.AsType[failure.Adviser](bulkhead.ErrFull)
		if !ok || adv.RetryAdvice().Class != failure.ClassPermanent {
			t.Fatalf("ErrFull advice = %v (ok %v), want permanent", adv, ok)
		}
		s := stage(t, 1)
		r, err := retry.New(retry.WithMaxAttempts(4))
		if err != nil {
			t.Fatal(err)
		}
		p := pipeline(t, r, s)
		h := newHolder(pipeline(t, s)) // occupy the only slot through the same stage
		h.start(t.Context(), 0)
		calls := 0
		err = p.Run(t.Context(), func(context.Context) error { calls++; return nil })
		x, ok := errors.AsType[*retry.Exhausted](err)
		if !ok || !errors.Is(x.Reason, retry.ErrPermanent) || !errors.Is(err, bulkhead.ErrFull) {
			t.Errorf("err = %v, want Exhausted(permanent) wrapping ErrFull", err)
		}
		if calls != 0 {
			t.Errorf("the operation ran %d times behind a full bulkhead", calls)
		}
		close(h.release)
		h.wg.Wait()
	})
}

func TestQueuedCallsGetSlotsInArrivalOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := stage(t, 1, bulkhead.WithQueue(3))
		var order []int
		var mu sync.Mutex
		release := make(chan struct{})
		var wg sync.WaitGroup
		for id := range 4 {
			wg.Go(func() {
				_ = pipeline(t, s).Run(t.Context(), func(context.Context) error {
					mu.Lock()
					order = append(order, id)
					mu.Unlock()
					<-release
					return nil
				})
			})
			synctest.Wait() // each call is running or queued before the next arrives
		}
		if _, queued := s.Stats(); queued != 3 {
			t.Fatalf("queued = %d, want 3", queued)
		}
		for range 4 {
			release <- struct{}{}
			synctest.Wait()
		}
		wg.Wait()
		for i, id := range order {
			if id != i {
				t.Fatalf("slots were granted in order %v, want 0 1 2 3", order)
			}
		}
	})
}

func TestAFullQueueShedsImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := stage(t, 1, bulkhead.WithQueue(1))
		h := newHolder(pipeline(t, s))
		h.start(t.Context(), 0) // running
		h.start(t.Context(), 1) // queued
		start := time.Now()
		h.start(t.Context(), 2) // shed
		if err := h.err(2); !errors.Is(err, bulkhead.ErrFull) {
			t.Errorf("err = %v, want ErrFull", err)
		}
		if time.Since(start) != 0 {
			t.Errorf("shedding waited %v", time.Since(start))
		}
		close(h.release)
		h.wg.Wait()
	})
}

func TestQueuedCallIsShedAfterMaxWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recorder{}
		s := stage(t, 1, bulkhead.WithQueue(1), bulkhead.WithMaxWait(2*time.Second), bulkhead.WithName("pool"))
		p, err := resilience.NewWith([]resilience.Option{resilience.WithObserver(rec)}, s)
		if err != nil {
			t.Fatal(err)
		}
		h := newHolder(p)
		h.start(t.Context(), 0)
		h.start(t.Context(), 1) // queued
		synctest.Sleep(2*time.Second - 1)
		if got := h.err(1); got != nil {
			t.Fatalf("shed %v early", got)
		}
		synctest.Sleep(1)
		if got := h.err(1); !errors.Is(got, bulkhead.ErrFull) {
			t.Errorf("err = %v, want ErrFull after the wait limit", got)
		}
		if _, queued := s.Stats(); queued != 0 {
			t.Errorf("queued = %d after the wait limit, want 0", queued)
		}
		rec.mu.Lock()
		defer rec.mu.Unlock()
		if len(rec.events) != 1 || rec.events[0].Kind != resilience.Rejected || rec.events[0].Stage != "pool" {
			t.Errorf("events = %+v, want one Rejected from pool", rec.events)
		}
		close(h.release)
		h.wg.Wait()
	})
}

func TestQueuedCallLeavesWhenItsContextEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := stage(t, 1, bulkhead.WithQueue(1))
		h := newHolder(pipeline(t, s))
		h.start(t.Context(), 0)
		errCancelled := errors.New("caller gave up")
		ctx, cancel := context.WithCancelCause(t.Context())
		h.start(ctx, 1) // queued
		cancel(errCancelled)
		synctest.Wait()
		if err := h.err(1); !errors.Is(err, errCancelled) {
			t.Errorf("err = %v, want the cancellation cause", err)
		}
		if _, queued := s.Stats(); queued != 0 {
			t.Errorf("queued = %d, want the cancelled call out of the queue", queued)
		}
		h.start(t.Context(), 2) // the freed queue place is usable
		if err := h.err(2); err != nil {
			t.Errorf("err = %v, want the call to queue", err)
		}
		close(h.release)
		h.wg.Wait()
	})
}

func TestACallWithAnEndedContextNeverTakesASlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := stage(t, 1)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		calls := 0
		if err := pipeline(t, s).Run(ctx, func(context.Context) error { calls++; return nil }); !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want context.Canceled", err)
		}
		if running, _ := s.Stats(); calls != 0 || running != 0 {
			t.Errorf("calls = %d, running = %d, want 0 and 0", calls, running)
		}
	})
}

func TestSlotIsReleasedWhenTheOperationFailsOrPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := stage(t, 1)
		p := pipeline(t, s)
		_ = p.Run(t.Context(), func(context.Context) error { return errBoom })
		func() {
			defer func() { _ = recover() }()
			_ = p.Run(t.Context(), func(context.Context) error { panic("bug") })
		}()
		if running, _ := s.Stats(); running != 0 {
			t.Errorf("running = %d, want the slot back", running)
		}
		if err := p.Run(t.Context(), pass); err != nil {
			t.Errorf("err = %v, want the next call to run", err)
		}
	})
}

// Under heavy contention the limit is never exceeded and every call ends up counted exactly once.
func TestConcurrencyNeverExceedsTheLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit, queue, callers = 4, 8, 100
		s := stage(t, limit, bulkhead.WithQueue(queue), bulkhead.WithMaxWait(50*time.Millisecond))
		p := pipeline(t, s)
		var cur, peak, ran, shed atomic.Int32
		var wg sync.WaitGroup
		for range callers {
			wg.Go(func() {
				err := p.Run(t.Context(), func(context.Context) error {
					n := cur.Add(1)
					peak.Store(max(peak.Load(), n))
					ran.Add(1)
					<-time.After(10 * time.Millisecond)
					cur.Add(-1)
					return nil
				})
				if errors.Is(err, bulkhead.ErrFull) {
					shed.Add(1)
				}
			})
		}
		wg.Wait()
		if peak.Load() > limit {
			t.Errorf("peak concurrency %d, limit %d", peak.Load(), limit)
		}
		if ran.Load()+shed.Load() != callers {
			t.Errorf("ran %d + shed %d != %d callers", ran.Load(), shed.Load(), callers)
		}
		if shed.Load() == 0 {
			t.Error("nothing was shed although the callers far exceeded limit + queue")
		}
	})
}

func TestNewRejectsInvalidConfiguration(t *testing.T) {
	tests := []struct {
		name  string
		limit int
		opts  []bulkhead.Option
	}{
		{"limit zero", 0, nil},
		{"negative limit", -1, nil},
		{"negative queue", 1, []bulkhead.Option{bulkhead.WithQueue(-1)}},
		{"negative max wait", 1, []bulkhead.Option{bulkhead.WithQueue(1), bulkhead.WithMaxWait(-time.Second)}},
		{"max wait without a queue", 1, []bulkhead.Option{bulkhead.WithMaxWait(time.Second)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if s, err := bulkhead.New(tt.limit, tt.opts...); !errors.Is(err, bulkhead.ErrInvalid) || s != nil {
				t.Errorf("New = (%v, %v), want ErrInvalid", s, err)
			}
		})
	}
}

func TestDescribeStatesTheBounds(t *testing.T) {
	d := stage(t, 8, bulkhead.WithQueue(2), bulkhead.WithMaxWait(time.Second)).Describe()
	if d.Kind != "bulkhead" || d.Multiplier > 1 || d.Text == "" {
		t.Errorf("Describe = %+v", d)
	}
}

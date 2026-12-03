package hedge_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tx0tx/retry/internal/breaker"
	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/hedge"
	"github.com/tx0tx/retry/internal/resilience"
	"github.com/tx0tx/retry/pkg/retry"
)

var (
	errBoom      = errors.New("boom")
	errTransient = failure.Transient(errBoom)
)

func stage(t testing.TB, after hedge.Delay, opts ...hedge.Option) *hedge.Stage {
	t.Helper()
	all := append([]hedge.Option{hedge.WithBudget(budget.Unlimited()), hedge.Idempotent()}, opts...)
	s, err := hedge.New(after, all...)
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

type recorder struct {
	mu     sync.Mutex
	events []resilience.Event
}

func (r *recorder) Observe(_ context.Context, e resilience.Event) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

func (r *recorder) kinds() []resilience.EventKind {
	r.mu.Lock()
	defer r.mu.Unlock()
	ks := make([]resilience.EventKind, 0, len(r.events))
	for i := range r.events {
		ks = append(ks, r.events[i].Kind)
	}
	return ks
}

// script describes what each attempt (by Attempt.Number) does: wait for a duration, then return err, unless its
// context ends first, in which case it records the cause and returns it.
type step struct {
	wait time.Duration
	err  error
}

type script struct {
	mu     sync.Mutex
	steps  map[int]step
	seen   []resilience.Attempt
	causes map[int]error
}

func newScript(steps map[int]step) *script {
	return &script{steps: steps, causes: map[int]error{}}
}

func (s *script) op(ctx context.Context, a resilience.Attempt) error {
	s.mu.Lock()
	s.seen = append(s.seen, a)
	st := s.steps[a.Number]
	s.mu.Unlock()
	select {
	case <-time.After(st.wait):
		return st.err
	case <-ctx.Done():
		s.mu.Lock()
		s.causes[a.Number] = context.Cause(ctx)
		s.mu.Unlock()
		return ctx.Err()
	}
}

func (s *script) attempts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.seen)
}

func TestAnAttemptThatAnswersBeforeTheDelayIsNotHedged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc := newScript(map[int]step{1: {wait: 10 * time.Millisecond}})
		p := pipeline(t, stage(t, hedge.Fixed(50*time.Millisecond)))
		start := time.Now()
		if runErr := p.RunAttempt(t.Context(), sc.op); runErr != nil {
			t.Fatal(runErr)
		}
		if sc.attempts() != 1 {
			t.Errorf("%d attempts, want 1", sc.attempts())
		}
		if got := time.Since(start); got != 10*time.Millisecond {
			t.Errorf("took %v, want 10ms", got)
		}
	})
}

func TestASlowAttemptIsHedgedAndTheHedgeWinsAndCancelsTheLoser(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recorder{}
		sc := newScript(map[int]step{1: {wait: time.Second}, 2: {wait: 20 * time.Millisecond}})
		s := stage(t, hedge.Fixed(50*time.Millisecond), hedge.WithName("h"))
		p, err := resilience.NewWith([]resilience.Option{resilience.WithObserver(rec)}, s)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if runErr := p.RunAttempt(t.Context(), sc.op); runErr != nil {
			t.Fatal(runErr)
		}
		if got := time.Since(start); got != 70*time.Millisecond {
			t.Errorf("took %v, want the delay plus the hedge's latency (70ms)", got)
		}
		if !errors.Is(sc.causes[1], hedge.ErrLost) {
			t.Errorf("the slow attempt was canceled with %v, want ErrLost", sc.causes[1])
		}
		first, second := sc.seen[0], sc.seen[1]
		if first.Hedged || first.Number != 1 || !first.Nested() {
			t.Errorf("first attempt = %+v, want number 1, not hedged, nested", first)
		}
		if !second.Hedged || second.Number != 2 || second.Prev != nil {
			t.Errorf("hedge = %+v, want number 2, hedged, no previous error", second)
		}
		want := []resilience.EventKind{resilience.HedgeLaunched, resilience.HedgeWon}
		if got := rec.kinds(); !slices.Equal(got, want) {
			t.Errorf("events = %v, want %v", got, want)
		}
	})
}

func TestThePrimaryWinningAfterAHedgeLaunchCancelsTheHedge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := &recorder{}
		sc := newScript(map[int]step{1: {wait: 60 * time.Millisecond}, 2: {wait: time.Second}})
		p, err := resilience.NewWith([]resilience.Option{resilience.WithObserver(rec)}, stage(t, hedge.Fixed(50*time.Millisecond)))
		if err != nil {
			t.Fatal(err)
		}
		if runErr := p.RunAttempt(t.Context(), sc.op); runErr != nil {
			t.Fatal(runErr)
		}
		if !errors.Is(sc.causes[2], hedge.ErrLost) {
			t.Errorf("the hedge was canceled with %v, want ErrLost", sc.causes[2])
		}
		if got := rec.kinds(); !slices.Equal(got, []resilience.EventKind{resilience.HedgeLaunched}) {
			t.Errorf("events = %v, want only HedgeLaunched (the primary won)", got)
		}
	})
}

func TestATransientFailureLaunchesTheNextAttemptAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc := newScript(map[int]step{1: {wait: 5 * time.Millisecond, err: errTransient}, 2: {wait: 5 * time.Millisecond}})
		p := pipeline(t, stage(t, hedge.Fixed(time.Hour)))
		start := time.Now()
		if err := p.RunAttempt(t.Context(), sc.op); err != nil {
			t.Fatal(err)
		}
		if got := time.Since(start); got != 10*time.Millisecond {
			t.Errorf("took %v, want 10ms: the second attempt starts when the first fails", got)
		}
		if prev := sc.seen[1].Prev; !errors.Is(prev, errBoom) {
			t.Errorf("second attempt Prev = %v, want the first's error", prev)
		}
	})
}

func TestAFatalFailureEndsTheCallAndCancelsTheRestWithItsErrorAsCause(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{"permanent", failure.Permanent(errBoom)},
		{"unclassified", errBoom},
		{"throttled", failure.Throttled(errBoom, time.Second)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sc := newScript(map[int]step{1: {wait: time.Second}, 2: {wait: 5 * time.Millisecond, err: tt.err}})
				p := pipeline(t, stage(t, hedge.Fixed(10*time.Millisecond), hedge.WithMaxAttempts(3)))
				err := p.RunAttempt(t.Context(), sc.op)
				if !errors.Is(err, errBoom) {
					t.Fatalf("err = %v, want the fatal error", err)
				}
				if !errors.Is(sc.causes[1], errBoom) {
					t.Errorf("the other attempt was canceled with %v, want the fatal error", sc.causes[1])
				}
				if sc.attempts() != 2 {
					t.Errorf("%d attempts, want 2: a fatal failure launches nothing more", sc.attempts())
				}
			})
		})
	}
}

func TestEveryAttemptFailingReturnsTheLastError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		last := failure.Transient(errors.New("second"))
		sc := newScript(map[int]step{1: {wait: time.Millisecond, err: errTransient}, 2: {wait: time.Millisecond, err: last}})
		p := pipeline(t, stage(t, hedge.Fixed(time.Hour)))
		if err := p.RunAttempt(t.Context(), sc.op); !errors.Is(err, last) {
			t.Errorf("err = %v, want the last attempt's error", err)
		}
		if sc.attempts() != 2 {
			t.Errorf("%d attempts, want 2", sc.attempts())
		}
	})
}

func TestNeverMoreThanTheCapRunAtOnce(t *testing.T) {
	for _, n := range []int{2, 3} {
		t.Run(string(rune('0'+n))+" attempts", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var cur, peak atomic.Int32
				p := pipeline(t, stage(t, hedge.Fixed(10*time.Millisecond), hedge.WithMaxAttempts(n)))
				err := p.Run(t.Context(), func(context.Context) error {
					c := cur.Add(1)
					peak.Store(max(peak.Load(), c))
					<-time.After(time.Second)
					cur.Add(-1)
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				if int(peak.Load()) != n {
					t.Errorf("peak concurrency %d, want %d", peak.Load(), n)
				}
			})
		})
	}
}

func TestHedgesLaunchAtEachDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var starts []time.Duration
		begin := time.Now()
		p := pipeline(t, stage(t, hedge.Fixed(10*time.Millisecond), hedge.WithMaxAttempts(3)))
		_ = p.Run(t.Context(), func(context.Context) error {
			mu.Lock()
			starts = append(starts, time.Since(begin))
			mu.Unlock()
			<-time.After(time.Second)
			return nil
		})
		want := []time.Duration{0, 10 * time.Millisecond, 20 * time.Millisecond}
		if !slices.Equal(starts, want) {
			t.Errorf("attempts started at %v, want %v", starts, want)
		}
	})
}

func TestADeniedBudgetMeansNoHedge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, err := budget.Ratio(0.1, 1) // one retry token in total, no deposits to speak of
		if err != nil {
			t.Fatal(err)
		}
		rec := &recorder{}
		p, err := resilience.NewWith([]resilience.Option{resilience.WithObserver(rec)},
			stage(t, hedge.Fixed(10*time.Millisecond), hedge.WithBudget(b)))
		if err != nil {
			t.Fatal(err)
		}
		slow := newScript(map[int]step{1: {wait: 100 * time.Millisecond}, 2: {wait: 100 * time.Millisecond}})
		for range 3 {
			if runErr := p.RunAttempt(t.Context(), slow.op); runErr != nil {
				t.Fatal(runErr)
			}
		}
		// Three calls: the burst token pays for one hedge, deposits of 0.1 each cannot buy another.
		if slow.attempts() != 4 {
			t.Errorf("%d attempts for 3 calls, want 4 (3 primaries and 1 hedge)", slow.attempts())
		}
		denied := 0
		for _, k := range rec.kinds() {
			if k == resilience.BudgetDenied {
				denied++
			}
		}
		if denied != 2 {
			t.Errorf("%d BudgetDenied events, want 2", denied)
		}
	})
}

func TestNoHedgeIsLaunchedWhenTheDeadlineComesFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
		defer cancel()
		sc := newScript(map[int]step{1: {wait: time.Second}})
		p := pipeline(t, stage(t, hedge.Fixed(50*time.Millisecond)))
		err := p.RunAttempt(ctx, sc.op)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("err = %v, want the deadline", err)
		}
		if sc.attempts() != 1 {
			t.Errorf("%d attempts, want 1: the hedge could not start before the deadline", sc.attempts())
		}
	})
}

func TestTheCallWaitsForEveryAttemptBeforeReturning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var finished atomic.Int32
		p := pipeline(t, stage(t, hedge.Fixed(10*time.Millisecond)))
		start := time.Now()
		err := p.RunAttempt(t.Context(), func(ctx context.Context, a resilience.Attempt) error {
			if a.Hedged {
				<-time.After(5 * time.Millisecond)
				finished.Add(1)
				return nil
			}
			<-ctx.Done()
			<-time.After(200 * time.Millisecond) // a loser that is slow to wind down
			finished.Add(1)
			return ctx.Err()
		})
		if err != nil {
			t.Fatal(err)
		}
		if finished.Load() != 2 {
			t.Errorf("%d attempts had finished when the call returned, want 2", finished.Load())
		}
		if got := time.Since(start); got != 215*time.Millisecond {
			t.Errorf("returned after %v, want 215ms (10ms + 5ms + the loser's 200ms)", got)
		}
	})
}

func TestACallerCancellationEndsEveryAttemptAndReturnsItsCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errGaveUp := errors.New("caller gave up")
		ctx, cancel := context.WithCancelCause(t.Context())
		sc := newScript(map[int]step{1: {wait: time.Hour}, 2: {wait: time.Hour}})
		p := pipeline(t, stage(t, hedge.Fixed(10*time.Millisecond)))
		go func() {
			<-time.After(30 * time.Millisecond)
			cancel(errGaveUp)
		}()
		if err := p.RunAttempt(ctx, sc.op); !errors.Is(err, errGaveUp) {
			t.Errorf("err = %v, want the caller's cause", err)
		}
		if sc.attempts() != 2 {
			t.Errorf("%d attempts, want 2", sc.attempts())
		}
	})
}

func TestAPanicInAnAttemptIsRaisedOnTheCallersGoroutine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sc := newScript(map[int]step{1: {wait: time.Hour}})
		p := pipeline(t, stage(t, hedge.Fixed(10*time.Millisecond)))
		var got any
		func() {
			defer func() { got = recover() }()
			_ = p.RunAttempt(t.Context(), func(ctx context.Context, a resilience.Attempt) error {
				if a.Hedged {
					panic("bug in the hedge")
				}
				return sc.op(ctx, a)
			})
		}()
		if got != "bug in the hedge" {
			t.Errorf("recovered %v, want the attempt's panic", got)
		}
		if sc.causes[1] == nil {
			t.Error("the other attempt was not canceled")
		}
	})
}

func TestDoKeepsTheValueOfTheFirstSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, stage(t, hedge.Fixed(10*time.Millisecond)))
		got, err := p.Do(t.Context(), func(context.Context) (string, error) {
			// Both attempts run the same function; the first one is slow and ignores cancellation.
			if first := time.Now(); first.Sub(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)) < 5*time.Millisecond {
				<-time.After(time.Second)
				return "slow primary", nil
			}
			return "fast hedge", nil
		})
		if err != nil || got != "fast hedge" {
			t.Errorf("Do = (%q, %v), want the hedge's value", got, err)
		}
	})
}

func TestALoserCanceledByTheHedgeIsNotAFailureForABreakerInsideIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		br, err := breaker.New(breaker.WithConsecutiveFailures(1))
		if err != nil {
			t.Fatal(err)
		}
		p := pipeline(t, stage(t, hedge.Fixed(10*time.Millisecond)), br)
		for range 5 {
			runErr := p.RunAttempt(t.Context(), func(ctx context.Context, a resilience.Attempt) error {
				if a.Hedged {
					return nil
				}
				<-ctx.Done()
				return context.Cause(ctx) // ErrLost: the loser reports its cancellation
			})
			if runErr != nil {
				t.Fatal(runErr)
			}
		}
		if got := br.State(); got != breaker.Closed {
			t.Errorf("breaker State = %v, want closed: hedge losers are not backend failures", got)
		}
	})
}

func TestARetryStageInsideTheHedgeMakesASingleAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, err := retry.New(retry.WithMaxAttempts(3))
		if err != nil {
			t.Fatal(err)
		}
		p := pipeline(t, stage(t, hedge.Fixed(time.Hour)), r)
		calls := 0
		err = p.Run(t.Context(), func(context.Context) error { calls++; return errTransient })
		if calls != 2 {
			t.Errorf("the operation ran %d times, want 2: the hedge's two attempts, each single-shot through the nested retry", calls)
		}
		if err == nil {
			t.Error("want the failure back")
		}
	})
}

func TestPipelineEnforcesTheStackingBound(t *testing.T) {
	r3 := func() *retry.Stage { return retry.Must(retry.New(retry.WithMaxAttempts(3))) }
	r2 := func() *retry.Stage { return retry.Must(retry.New(retry.WithMaxAttempts(2))) }
	h := func(n int) *hedge.Stage { return stage(t, hedge.Fixed(time.Second), hedge.WithMaxAttempts(n)) }
	tests := []struct {
		name    string
		stages  []resilience.Stage
		opts    []resilience.Option
		wantErr bool
		wantMax int
	}{
		{"hedge of 2 inside retry of 3 is 6", []resilience.Stage{r3(), h(2)}, nil, false, 6},
		{"retry of 2 outside hedge of 3 is 6", []resilience.Stage{r2(), h(3)}, nil, false, 6},
		{"hedge of 3 with retry of 3 is 9 and refused", []resilience.Stage{r3(), h(3)}, nil, true, 0},
		{"the refusal can be overridden explicitly", []resilience.Stage{r3(), h(3)}, []resilience.Option{resilience.AllowStacking()}, false, 9},
		{"a hedge alone is its own cap", []resilience.Stage{h(3)}, nil, false, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := resilience.NewWith(tt.opts, tt.stages...)
			if (err != nil) != tt.wantErr {
				t.Fatalf("New err = %v, want error: %v", err, tt.wantErr)
			}
			if err == nil && p.MaxAttempts() != tt.wantMax {
				t.Errorf("MaxAttempts = %d, want %d", p.MaxAttempts(), tt.wantMax)
			}
		})
	}
}

func TestNewRequiresABudgetAndAnIdempotencyDeclaration(t *testing.T) {
	tests := []struct {
		name  string
		after hedge.Delay
		opts  []hedge.Option
		want  string
	}{
		{"no budget", hedge.Fixed(time.Second), []hedge.Option{hedge.Idempotent()}, "budget"},
		{"no idempotency declaration", hedge.Fixed(time.Second), []hedge.Option{hedge.WithBudget(budget.Unlimited())}, "Idempotent"},
		{"nil budget", hedge.Fixed(time.Second), []hedge.Option{hedge.Idempotent(), hedge.WithBudget(nil)}, "budget"},
		{"nil delay", nil, []hedge.Option{hedge.Idempotent(), hedge.WithBudget(budget.Unlimited())}, "delay"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, err := hedge.New(tt.after, tt.opts...)
			if !errors.Is(err, hedge.ErrInvalid) || s != nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("New = (%v, %v), want ErrInvalid mentioning %q", s, err, tt.want)
			}
		})
	}
}

func TestNewRejectsInvalidConfiguration(t *testing.T) {
	base := []hedge.Option{hedge.Idempotent(), hedge.WithBudget(budget.Unlimited())}
	tests := []struct {
		name  string
		after hedge.Delay
		opt   hedge.Option
	}{
		{"one attempt is no hedge", hedge.Fixed(time.Second), hedge.WithMaxAttempts(1)},
		{"four attempts is above the cap", hedge.Fixed(time.Second), hedge.WithMaxAttempts(4)},
		{"a large cap is still refused", hedge.Fixed(time.Second), hedge.WithMaxAttempts(64)},
		{"zero delay", hedge.Fixed(0), hedge.WithName("x")},
		{"negative delay", hedge.Fixed(-time.Second), hedge.WithName("x")},
		{"quantile of zero", hedge.Quantile(0, 100, time.Second), hedge.WithName("x")},
		{"quantile of one", hedge.Quantile(1, 100, time.Second), hedge.WithName("x")},
		{"quantile window too small", hedge.Quantile(0.9, 3, time.Second), hedge.WithName("x")},
		{"quantile fallback zero", hedge.Quantile(0.9, 100, 0), hedge.WithName("x")},
		{"nil classifier", hedge.Fixed(time.Second), hedge.WithClassifier(nil)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if s, err := hedge.New(tt.after, append(slices.Clone(base), tt.opt)...); !errors.Is(err, hedge.ErrInvalid) || s != nil {
				t.Errorf("New = (%v, %v), want ErrInvalid", s, err)
			}
		})
	}
}

func TestQuantileDelayLearnsFromObservedLatencies(t *testing.T) {
	d := hedge.Quantile(0.9, 20, 77*time.Millisecond)
	if got := d.Next(); got != 77*time.Millisecond {
		t.Fatalf("before any sample Next = %v, want the fallback", got)
	}
	for i := 1; i <= 20; i++ {
		d.Observe(time.Duration(i) * time.Millisecond)
	}
	if got := d.Next(); got != 18*time.Millisecond {
		t.Errorf("p90 of 1..20ms = %v, want 18ms", got)
	}
	for range 20 { // the window slides: only fast calls remain
		d.Observe(2 * time.Millisecond)
	}
	if got := d.Next(); got != 2*time.Millisecond {
		t.Errorf("after the window refilled with 2ms calls Next = %v, want 2ms", got)
	}
}

func TestLearnedDelayDrivesTheHedge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := hedge.Quantile(0.5, 20, 100*time.Millisecond)
		p := pipeline(t, stage(t, d))
		fast := func(context.Context) error { <-time.After(10 * time.Millisecond); return nil }
		for range 20 {
			if err := p.Run(t.Context(), fast); err != nil {
				t.Fatal(err)
			}
		}
		if got := d.Next(); got != 10*time.Millisecond {
			t.Fatalf("learned delay = %v, want 10ms", got)
		}
		var attempts atomic.Int32
		start := time.Now()
		err := p.RunAttempt(t.Context(), func(ctx context.Context, a resilience.Attempt) error {
			attempts.Add(1)
			if a.Hedged {
				return nil
			}
			<-ctx.Done()
			return ctx.Err()
		})
		if err != nil || attempts.Load() != 2 || time.Since(start) != 10*time.Millisecond {
			t.Errorf("err %v, %d attempts, took %v; want a hedge after the learned 10ms", err, attempts.Load(), time.Since(start))
		}
	})
}

func TestDescribeReportsTheMultiplier(t *testing.T) {
	d := stage(t, hedge.Fixed(50*time.Millisecond), hedge.WithMaxAttempts(3)).Describe()
	if d.Kind != "hedge" || d.Multiplier != 3 || !strings.Contains(d.Text, "50ms") {
		t.Errorf("Describe = %+v", d)
	}
}

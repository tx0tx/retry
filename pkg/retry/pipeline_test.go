package retry

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/bulkhead"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/hedge"
	"github.com/tx0tx/retry/internal/resilience"
)

// These tests compose the retry stage with the others the way a Policy does not: in orders that show the
// nesting guard and the stacking bound.

func hedgeStage(t testing.TB, n int) *hedge.Stage {
	t.Helper()
	h, err := hedge.New(hedge.Fixed(time.Hour), hedge.WithMaxAttempts(n), hedge.WithBudget(budget.Unlimited()),
		hedge.Idempotent())
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestARetryStageInsideAHedgeMakesASingleAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := pipeline(t, hedgeStage(t, 2), mkStage(t, Attempts(3)))
		calls := 0
		err := p.Run(t.Context(), func(context.Context) error { calls++; return errTransient })
		if calls != 2 {
			t.Errorf("the operation ran %d times, want 2: the hedge's two attempts, each single-shot through the nested retry", calls)
		}
		if err == nil {
			t.Error("want the failure back")
		}
	})
}

func TestTheStackingBoundIsTheProductOfRetryAndHedge(t *testing.T) {
	tests := []struct {
		name    string
		stages  []resilience.Stage
		opts    []resilience.Option
		wantErr bool
		wantMax int
	}{
		{"hedge of 2 inside retry of 3 is 6", []resilience.Stage{mkStage(t, Attempts(3)), hedgeStage(t, 2)}, nil, false, 6},
		{"retry of 2 outside hedge of 3 is 6", []resilience.Stage{mkStage(t, Attempts(2)), hedgeStage(t, 3)}, nil, false, 6},
		{"hedge of 3 with retry of 3 is 9 and refused", []resilience.Stage{mkStage(t, Attempts(3)), hedgeStage(t, 3)}, nil, true, 0},
		{"the refusal can be overridden explicitly", []resilience.Stage{mkStage(t, Attempts(3)), hedgeStage(t, 3)}, []resilience.Option{resilience.AllowStacking()}, false, 9},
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

func TestARetryOutsideAFullBulkheadDoesNotRetryIntoIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bh, err := bulkhead.New(1)
		if err != nil {
			t.Fatal(err)
		}
		p := pipeline(t, mkStage(t, Attempts(4)), bh)
		release := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			_ = pipeline(t, bh).Run(t.Context(), func(context.Context) error { <-release; return nil })
		})
		synctest.Wait()
		calls := 0
		err = p.Run(t.Context(), func(context.Context) error { calls++; return nil })
		x := exhausted(t, err)
		if !errors.Is(x.reason, errPermanent) || !errors.Is(err, ErrFull) {
			t.Errorf("err = %v, want Exhausted(permanent) wrapping ErrFull", err)
		}
		if calls != 0 || x.Attempts() != 1 {
			t.Errorf("the operation ran %d times and the stage counted %d attempts; want 0 and 1", calls, x.Attempts())
		}
		close(release)
		wg.Wait()
	})
}

func TestTheDefaultClassifierRetriesWhatCarriesNoAdvice(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want failure.Class
	}{
		{"a plain error", errBoom, failure.ClassTransient},
		{"a deadline error from a live context", context.DeadlineExceeded, failure.ClassTransient},
		{"a marked permanent error", Permanent(errBoom), failure.ClassPermanent},
		{"an error with a wait", After(errBoom, time.Second), failure.ClassThrottled},
		{"an open breaker", ErrOpen, failure.ClassPermanent},
		{"a full bulkhead", ErrFull, failure.ClassPermanent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := classify(tt.err).Class; got != tt.want {
				t.Errorf("class = %v, want %v", got, tt.want)
			}
		})
	}
}

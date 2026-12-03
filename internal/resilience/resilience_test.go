package resilience_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/tx0tx/retry/internal/resilience"
)

var errBoom = errors.New("boom")

// tag is a stage that records when it is entered and leaves the call alone.
type tag struct {
	name string
	d    resilience.Description
	log  *[]string
}

func (s *tag) Wrap(next resilience.Op) resilience.Op {
	return func(ctx context.Context, a resilience.Attempt) error {
		*s.log = append(*s.log, s.name)
		return next(ctx, a)
	}
}

func (s *tag) Describe() resilience.Description { return s.d }

func TestStagesRunOutermostFirst(t *testing.T) {
	var order []string
	p := resilience.Must(resilience.New(
		&tag{name: "outer", log: &order}, &tag{name: "middle", log: &order}, &tag{name: "inner", log: &order}))
	if err := p.Run(t.Context(), func(context.Context) error { order = append(order, "fn"); return nil }); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(order, ","); got != "outer,middle,inner,fn" {
		t.Errorf("order = %s", got)
	}
}

func TestEmptyPipelineCallsTheFunction(t *testing.T) {
	p := resilience.Must(resilience.New())
	got, err := p.Do(t.Context(), func(context.Context) (int, error) { return 7, nil })
	if err != nil || got != 7 {
		t.Errorf("Do = (%d, %v), want (7, nil)", got, err)
	}
	if p.MaxAttempts() != 1 {
		t.Errorf("MaxAttempts = %d, want 1", p.MaxAttempts())
	}
}

func TestDoReturnsZeroValueOnError(t *testing.T) {
	p := resilience.Must(resilience.New())
	got, err := p.Do(t.Context(), func(context.Context) (string, error) { return "partial", errBoom })
	if !errors.Is(err, errBoom) || got != "" {
		t.Errorf("Do = (%q, %v), want (\"\", boom)", got, err)
	}
}

func TestRunAttemptPassesAttemptMetadata(t *testing.T) {
	p := resilience.Must(resilience.New())
	err := p.RunAttempt(t.Context(), func(_ context.Context, a resilience.Attempt) error {
		if a.Number != 1 || a.Retry != 0 || a.Hedged || a.Prev != nil || a.Nested() {
			t.Errorf("first attempt = %+v", a)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRunIsUsableBehindAnInterface(t *testing.T) {
	type runner interface {
		Run(context.Context, func(context.Context) error) error
	}
	var r runner = resilience.Must(resilience.New())
	if err := r.Run(t.Context(), func(context.Context) error { return errBoom }); !errors.Is(err, errBoom) {
		t.Errorf("err = %v", err)
	}
}

func TestDoKeepsTheFirstSuccessfulResult(t *testing.T) {
	// A stage that runs the operation twice, like two hedged attempts, must not let the later one win.
	twice := stageFunc(func(next resilience.Op) resilience.Op {
		return func(ctx context.Context, a resilience.Attempt) error {
			if err := next(ctx, a); err != nil {
				return err
			}
			return next(ctx, a)
		}
	})
	p := resilience.Must(resilience.New(twice))
	n := 0
	got, err := p.Do(t.Context(), func(context.Context) (int, error) { n++; return n, nil })
	if err != nil || got != 1 {
		t.Errorf("Do = (%d, %v), want the first result 1", got, err)
	}
}

type stageFunc func(next resilience.Op) resilience.Op

func (f stageFunc) Wrap(next resilience.Op) resilience.Op { return f(next) }
func (stageFunc) Describe() resilience.Description        { return resilience.Description{Kind: "func"} }

func TestDoIsSafeUnderConcurrentAttempts(t *testing.T) {
	fanOut := stageFunc(func(next resilience.Op) resilience.Op {
		return func(ctx context.Context, a resilience.Attempt) error {
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() { _ = next(ctx, a) })
			}
			wg.Wait()
			return nil
		}
	})
	p := resilience.Must(resilience.New(fanOut))
	if _, err := p.Do(t.Context(), func(context.Context) (int, error) { return 1, nil }); err != nil {
		t.Fatal(err)
	}
}

func TestNewValidation(t *testing.T) {
	multi := func(n int, kind string, guarded bool) resilience.Stage {
		return &tag{name: kind, d: resilience.Description{Kind: kind, Multiplier: n, Guarded: guarded}, log: new([]string)}
	}
	shared := multi(2, "shared", false)
	tests := []struct {
		name    string
		opts    []resilience.Option
		stages  []resilience.Stage
		wantErr string
		wantMax int
	}{
		{"a single retry above the cap is fine", nil, []resilience.Stage{multi(10, "retry", false)}, "", 10},
		{"nil stage", nil, []resilience.Stage{nil}, "nil", 0},
		{"same stage twice", nil, []resilience.Stage{shared, shared}, "same value", 0},
		{"two retries multiply past the cap", nil, []resilience.Stage{multi(3, "retry", false), multi(3, "retry", false)}, "9 attempts", 0},
		{
			"stacking is allowed on request",
			[]resilience.Option{resilience.AllowStacking()},
			[]resilience.Stage{multi(3, "retry", false), multi(3, "retry", false)},
			"", 9,
		},
		{
			"a guarded stage inside another does not multiply", nil,
			[]resilience.Stage{multi(3, "retry", true), multi(3, "retry", true)},
			"", 3,
		},
		{
			"an unguarded stage inside another multiplies", nil,
			[]resilience.Stage{multi(3, "retry", true), multi(2, "hedge", false)},
			"", 6,
		},
		{
			"per-attempt timeout outside the retry is an overall timeout in disguise", nil,
			[]resilience.Stage{multi(0, "timeout.attempt", false), multi(3, "retry", true)},
			"per-attempt timeout", 0,
		},
		{
			"per-attempt timeout inside the retry is fine", nil,
			[]resilience.Stage{multi(3, "retry", true), multi(0, "timeout.attempt", false)},
			"", 3,
		},
		{
			"per-attempt timeout without any retry is fine", nil,
			[]resilience.Stage{multi(0, "timeout.attempt", false)},
			"", 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := resilience.NewWith(tt.opts, tt.stages...)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want it to mention %q", err, tt.wantErr)
				}
				if !strings.Contains(err.Error(), "invalid pipeline") {
					t.Errorf("err %v does not say it is an invalid pipeline", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if p.MaxAttempts() != tt.wantMax {
				t.Errorf("MaxAttempts = %d, want %d", p.MaxAttempts(), tt.wantMax)
			}
		})
	}
}

func TestMustPanicsOnError(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("Must did not panic")
		}
	}()
	resilience.Must(resilience.New(nil))
}

func TestExplainListsStagesAndWorstCase(t *testing.T) {
	var log []string
	p := resilience.Must(resilience.New(&tag{d: resilience.Description{Kind: "retry", Multiplier: 3, Text: "up to 3 attempts"}, log: &log}))
	got := p.Explain()
	for _, want := range []string{"1. retry: up to 3 attempts", "worst case: 3 attempts per call"} {
		if !strings.Contains(got, want) {
			t.Errorf("Explain() = %q, missing %q", got, want)
		}
	}
}

type recorder struct{ events []resilience.Event }

func (r *recorder) Observe(_ context.Context, e resilience.Event) { r.events = append(r.events, e) }

func rejecting() resilience.Stage {
	return stageFunc(func(next resilience.Op) resilience.Op {
		return func(ctx context.Context, a resilience.Attempt) error {
			a.Emit(ctx, resilience.Event{Kind: resilience.Rejected, Stage: "s"})
			return next(ctx, a)
		}
	})
}

func TestEmitReachesTheObserverWithTheAttempt(t *testing.T) {
	rec := &recorder{}
	p := resilience.Must(resilience.NewWith([]resilience.Option{resilience.WithObserver(rec)}, rejecting()))
	_ = p.Run(t.Context(), func(context.Context) error { return nil })
	if len(rec.events) != 1 {
		t.Fatalf("got %d events, want 1", len(rec.events))
	}
	if e := rec.events[0]; e.Kind != resilience.Rejected || e.Stage != "s" || e.Attempt.Number != 1 {
		t.Errorf("event = %+v", e)
	}
}

func TestEmitWithoutObserverIsHarmless(t *testing.T) {
	p := resilience.Must(resilience.New(rejecting()))
	if err := p.Run(t.Context(), func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
}

type panicker struct{}

func (panicker) Observe(context.Context, resilience.Event) { panic("observer bug") }

func TestPanickingObserverNeverBreaksACallAndIsReportedOnce(t *testing.T) {
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })

	p := resilience.Must(resilience.NewWith([]resilience.Option{resilience.WithObserver(panicker{})},
		rejecting(), rejecting()))
	for range 3 {
		if err := p.Run(t.Context(), func(context.Context) error { return errBoom }); !errors.Is(err, errBoom) {
			t.Fatalf("err = %v, want the operation's error", err)
		}
	}
	if n := strings.Count(buf.String(), "observer panicked"); n != 1 {
		t.Errorf("panic reported %d times, want once:\n%s", n, buf.String())
	}
}

func TestMultiFansOutInOrderAndSkipsNil(t *testing.T) {
	a, b := &recorder{}, &recorder{}
	m := resilience.Multi(a, nil, b)
	m.Observe(t.Context(), resilience.Event{Kind: resilience.GaveUp})
	if len(a.events) != 1 || len(b.events) != 1 {
		t.Errorf("fan-out delivered %d and %d events, want 1 and 1", len(a.events), len(b.events))
	}
	if single := resilience.Multi(nil, a); single != resilience.Observer(a) {
		t.Error("Multi with one live observer should return it unchanged")
	}
}

func TestEventKindString(t *testing.T) {
	if got := resilience.GaveUp.String(); got != "gave_up" {
		t.Errorf("GaveUp.String() = %q", got)
	}
	if got := resilience.EventKind(0).String(); got != "unknown" {
		t.Errorf("zero kind = %q, want unknown", got)
	}
	if got := resilience.EventKind(200).String(); got != "unknown" {
		t.Errorf("out of range kind = %q, want unknown", got)
	}
}

func TestNestMarksAnAttemptWithoutChangingTheOriginal(t *testing.T) {
	var a resilience.Attempt
	n := a.Nest()
	if a.Nested() || !n.Nested() {
		t.Errorf("Nest() mutated its receiver or failed to mark the copy")
	}
}

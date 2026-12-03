package slogobs_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/failure"
	slogretry "github.com/tx0tx/retry/internal/slogobs"
	"github.com/tx0tx/retry/internal/resilience"
	"github.com/tx0tx/retry/pkg/retry"
)

func run(t *testing.T, level slog.Level, fn func(context.Context) error) string {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: level}))
	s, err := retry.New(retry.WithName("db"), retry.WithBackoff(backoff.Constant(time.Second)), retry.WithBudget(budget.Unlimited()))
	if err != nil {
		t.Fatal(err)
	}
	p, err := resilience.NewWith([]resilience.Option{resilience.WithObserver(slogretry.New(logger))}, s)
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Run(t.Context(), fn)
	return buf.String()
}

func TestFirstAttemptSuccessLogsNothingEvenAtDebug(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if got := run(t, slog.LevelDebug, func(context.Context) error { return nil }); got != "" {
			t.Errorf("logged %q", got)
		}
	})
}

func TestRetriesAndGivingUpAreLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := run(t, slog.LevelInfo, func(context.Context) error { return failure.Transient(errors.New("boom")) })
		for _, want := range []string{
			`level=WARN msg=retrying retry.stage=db retry.attempt=1 retry.delay=1s`,
			`level=ERROR msg="giving up"`,
			"max attempts reached after 3 attempts",
		} {
			if !strings.Contains(got, want) {
				t.Errorf("log missing %q:\n%s", want, got)
			}
		}
		if strings.Contains(got, "attempt failed") {
			t.Errorf("debug lines leaked at info level:\n%s", got)
		}
	})
}

func TestDebugLevelAddsFailedAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := run(t, slog.LevelDebug, func(context.Context) error { return failure.Transient(errors.New("boom")) })
		if n := strings.Count(got, `msg="attempt failed"`); n != 3 {
			t.Errorf("%d failed-attempt lines, want 3:\n%s", n, got)
		}
	})
}

func TestNilLoggerFallsBackToTheDefault(t *testing.T) {
	if slogretry.New(nil) == nil {
		t.Fatal("New(nil) returned nil")
	}
}

func TestEveryEventKindIsHandled(t *testing.T) {
	var buf bytes.Buffer
	o := slogretry.New(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	for k := resilience.AttemptStart; k <= resilience.NestedSkipped; k++ {
		buf.Reset()
		o.Observe(t.Context(), resilience.Event{Kind: k, Stage: "s", From: 1, To: 2, Err: errors.New("x")})
		if (k == resilience.AttemptStart) != (buf.Len() == 0) {
			t.Errorf("kind %v: logged %q", k, buf.String())
		}
	}
}

package failure_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/tx0tx/retry/internal/failure"
)

var errBoom = errors.New("boom")

type selfAdvisedError struct{ adv failure.Advice }

func (selfAdvisedError) Error() string                 { return "self advised" }
func (s selfAdvisedError) RetryAdvice() failure.Advice { return s.adv }

type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return false }

var _ net.Error = timeoutError{}

func TestDefaultClassification(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		err  error
		want failure.Advice
	}{
		{"nil error carries no advice", nil, failure.Advice{}},
		{"plain error is unknown", errBoom, failure.Advice{}},
		{
			"error that advises itself keeps its advice",
			selfAdvisedError{failure.Advice{Class: failure.ClassTransient, After: time.Second}},
			failure.Advice{Class: failure.ClassTransient, After: time.Second},
		},
		{
			"advice survives wrapping", fmt.Errorf("call: %w", selfAdvisedError{failure.Advice{Class: failure.ClassPermanent}}),
			failure.Advice{Class: failure.ClassPermanent},
		},
		{
			"advice wins over context cancellation",
			selfAdvisedError{failure.Advice{Class: failure.ClassTransient}},
			failure.Advice{Class: failure.ClassTransient},
		},
		{"canceled context is permanent", context.Canceled, failure.Advice{Class: failure.ClassPermanent}},
		{"wrapped cancellation is permanent", fmt.Errorf("get: %w", context.Canceled), failure.Advice{Class: failure.ClassPermanent}},
		{"attempt timeout is transient", fmt.Errorf("get: %w", failure.ErrAttemptTimeout), failure.Advice{Class: failure.ClassTransient}},
		{"bare deadline exceeded is permanent", context.DeadlineExceeded, failure.Advice{Class: failure.ClassPermanent}},
		{"network timeout is transient", timeoutError{}, failure.Advice{Class: failure.ClassTransient}},
		{"unexpected EOF is transient", io.ErrUnexpectedEOF, failure.Advice{Class: failure.ClassTransient}},
		{"connection reset is transient", fmt.Errorf("read: %w", syscall.ECONNRESET), failure.Advice{Class: failure.ClassTransient}},
		{"connection refused is transient", syscall.ECONNREFUSED, failure.Advice{Class: failure.ClassTransient}},
		{"plain EOF is unknown", io.EOF, failure.Advice{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := failure.Default(tt.err); got != tt.want {
				t.Errorf("Default(%v) = %+v, want %+v", tt.err, got, tt.want)
			}
		})
	}
}

func TestWrappers(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		err  error
		want failure.Advice
	}{
		{"Permanent", failure.Permanent(errBoom), failure.Advice{Class: failure.ClassPermanent}},
		{"Transient", failure.Transient(errBoom), failure.Advice{Class: failure.ClassTransient}},
		{"Throttled with delay", failure.Throttled(errBoom, 2*time.Second), failure.Advice{Class: failure.ClassThrottled, After: 2 * time.Second}},
		{"Throttled drops a negative delay", failure.Throttled(errBoom, -time.Second), failure.Advice{Class: failure.ClassThrottled}},
		{"NotReady is transient and benign", failure.NotReady(errBoom), failure.Advice{Class: failure.ClassTransient, Benign: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := failure.Default(tt.err); got != tt.want {
				t.Errorf("advice = %+v, want %+v", got, tt.want)
			}
			if !errors.Is(tt.err, errBoom) {
				t.Error("wrapper does not unwrap to the original error")
			}
			if tt.err.Error() != errBoom.Error() {
				t.Errorf("Error() = %q, want the wrapped message", tt.err.Error())
			}
		})
	}
}

func TestWrappersKeepNil(t *testing.T) {
	t.Parallel()
	for name, got := range map[string]error{
		"Permanent": failure.Permanent(nil),
		"Transient": failure.Transient(nil),
		"Throttled": failure.Throttled(nil, time.Second),
		"NotReady":  failure.NotReady(nil),
	} {
		if got != nil {
			t.Errorf("%s(nil) = %v, want nil", name, got)
		}
	}
}

func TestFromPredicate(t *testing.T) {
	t.Parallel()
	c := failure.FromPredicate(func(err error) bool { return errors.Is(err, errBoom) })
	tests := []struct {
		name string
		err  error
		want failure.Class
	}{
		{"accepted error is transient", fmt.Errorf("x: %w", errBoom), failure.ClassTransient},
		{"rejected error is permanent", io.EOF, failure.ClassPermanent},
		{"self advice outranks the predicate", selfAdvisedError{failure.Advice{Class: failure.ClassThrottled}}, failure.ClassThrottled},
		{"nil has no class", nil, failure.ClassUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := c(tt.err).Class; got != tt.want {
				t.Errorf("class = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestClassString(t *testing.T) {
	t.Parallel()
	for c, want := range map[failure.Class]string{
		failure.ClassUnknown: "unknown", failure.ClassTransient: "transient",
		failure.ClassThrottled: "throttled", failure.ClassPermanent: "permanent", failure.Class(99): "invalid",
	} {
		if got := c.String(); got != want {
			t.Errorf("Class(%d).String() = %q, want %q", c, got, want)
		}
	}
}

func FuzzDefault(f *testing.F) {
	f.Add("boom", uint8(0))
	f.Add("", uint8(3))
	f.Fuzz(func(t *testing.T, msg string, wrapDepth uint8) {
		err := errors.New(msg)
		for range wrapDepth % 8 {
			err = fmt.Errorf("layer: %w", err)
		}
		if got := failure.Default(err); got.After != 0 || got.Exact {
			t.Errorf("an error without advice got a delay: %+v", got)
		}
	})
}

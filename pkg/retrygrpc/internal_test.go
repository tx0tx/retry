package retrygrpc

import (
	"errors"
	"testing"
	"time"

	"github.com/tx0tx/retry/internal/failure"
)

func TestNonStatusErrorsAreRetried(t *testing.T) {
	if got := classify(errors.New("mystery"), nil); got.Class != failure.ClassTransient {
		t.Errorf("Classify(plain error) = %v, want transient", got)
	}
}

func TestParsePushback(t *testing.T) {
	tests := []struct {
		in   string
		want time.Duration
		ok   bool
	}{
		{"0", time.Nanosecond, true},
		{"1", time.Millisecond, true},
		{" 250 ", 250 * time.Millisecond, true},
		{"99999999999", maxPushback, true},
		{"99999999999999999999999", maxPushback, true},
		{"-1", 0, false},
		{"-99999999999999999999999", 0, false},
		{"", 0, false},
		{"abc", 0, false},
		{"1e3", 0, false},
	}
	for _, tt := range tests {
		got, ok := parsePushback(tt.in)
		if got != tt.want || ok != tt.ok {
			t.Errorf("ParsePushback(%q) = (%v, %v), want (%v, %v)", tt.in, got, ok, tt.want, tt.ok)
		}
	}
}

func FuzzParsePushbackIsBounded(f *testing.F) {
	for _, s := range []string{"", "0", "-1", "250", "9223372036854775807", "9223372036854775808", "+5", "1_000"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		d, ok := parsePushback(s)
		if d < 0 || d > maxPushback || (!ok && d != 0) || (ok && d == 0) {
			t.Fatalf("ParsePushback(%q) = (%v, %v)", s, d, ok)
		}
	})
}

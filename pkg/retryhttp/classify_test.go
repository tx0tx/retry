package retryhttp

import (
	"math"
	"net/http"
	"strconv"
	"testing"
	"time"

	"context"
	"errors"
	"testing/synctest"

	"github.com/tx0tx/retry/pkg/retry"
)

var epoch = time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

func TestRetryAfterParsesSecondsAndDates(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  time.Duration
		ok    bool
	}{
		{"seconds", "120", 120 * time.Second, true},
		{"zero", "0", 0, true},
		{"padded", "  7 ", 7 * time.Second, true},
		{"date in the future", epoch.Add(90 * time.Second).Format(http.TimeFormat), 90 * time.Second, true},
		{"date in the past", epoch.Add(-time.Hour).Format(http.TimeFormat), 0, true},
		{"seconds above the cap", "99999999", maxRetryAfter, true},
		{"seconds overflowing int64", "99999999999999999999999999", maxRetryAfter, true},
		{"date above the cap", epoch.Add(48 * time.Hour).Format(http.TimeFormat), maxRetryAfter, true},
		{"negative", "-5", 0, false},
		{"fraction", "1.5", 0, false},
		{"empty", "", 0, false},
		{"garbage", "soon", 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := RetryAfter(tt.value, epoch)
			if got != tt.want || ok != tt.ok {
				t.Errorf("RetryAfter(%q) = (%v, %v), want (%v, %v)", tt.value, got, ok, tt.want, tt.ok)
			}
		})
	}
}

func FuzzRetryAfterIsBoundedAndNeverPanics(f *testing.F) {
	for _, s := range []string{"", "0", "-1", "120", "Wed, 21 Oct 2026 07:28:00 GMT", strconv.Itoa(math.MaxInt64), "9999999999999999999999"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, value string) {
		d, ok := RetryAfter(value, epoch)
		if d < 0 || d > maxRetryAfter {
			t.Fatalf("RetryAfter(%q) = %v, outside [0, %v]", value, d, maxRetryAfter)
		}
		if !ok && d != 0 {
			t.Fatalf("RetryAfter(%q) = %v with ok=false", value, d)
		}
	})
}

func TestRetryableStatusMapsStatusesToRetries(t *testing.T) {
	tests := []struct {
		code       int
		retryAfter string
		retried    bool
		wantWait   time.Duration // the floor the error asks for; zero when none
	}{
		{200, "", false, 0},
		{404, "", false, 0},
		{501, "", false, 0},
		{408, "", true, 0},
		{500, "", true, 0},
		{502, "", true, 0},
		{504, "", true, 0},
		{429, "", true, 0},
		{503, "", true, 0},
		{429, "5", true, 5 * time.Second},
		{503, "5", true, 5 * time.Second},
		{502, "1", true, time.Second},
		{503, "-3", true, 0},
		{200, "5", false, 0},
	}
	for _, tt := range tests {
		t.Run(strconv.Itoa(tt.code)+"/"+tt.retryAfter, func(t *testing.T) {
			resp := &http.Response{StatusCode: tt.code, Header: http.Header{}}
			if tt.retryAfter != "" {
				resp.Header.Set("Retry-After", tt.retryAfter)
			}
			err := retryableStatus(resp, epoch)
			if (err != nil) != tt.retried {
				t.Fatalf("retryableStatus = %v, want an error: %v", err, tt.retried)
			}
			if err == nil {
				return
			}
			if se, ok := errors.AsType[*statusError](err); !ok || se.code != tt.code {
				t.Errorf("error %v does not carry the status %d", err, tt.code)
			}
			got := waitOf(t, err)
			if got < tt.wantWait || got > tt.wantWait+time.Millisecond { // the backoff adds at most a nanosecond
				t.Errorf("wait = %v, want %v", got, tt.wantWait)
			}
		})
	}
}

// waitOf measures the floor on the wait that err asks for, through the public API: the time a policy with
// a negligible backoff waits before the second attempt.
func waitOf(t *testing.T, err error) time.Duration {
	t.Helper()
	var wait time.Duration
	synctest.Test(t, func(t *testing.T) {
		api := retry.New(retry.Backoff(time.Nanosecond, time.Nanosecond), retry.NoBudget())
		start := time.Now()
		calls := 0
		_ = api.Run(t.Context(), func(context.Context) error {
			calls++
			if calls == 1 {
				return err
			}
			wait = time.Since(start)
			return nil
		})
	})
	return wait
}

func TestIdempotentFollowsRFC9110AndTheIdempotencyKey(t *testing.T) {
	tests := []struct {
		method string
		key    string
		want   bool
	}{
		{"GET", "", true},
		{"HEAD", "", true},
		{"OPTIONS", "", true},
		{"TRACE", "", true},
		{"PUT", "", true},
		{"DELETE", "", true},
		{"", "", true},
		{"POST", "", false},
		{"PATCH", "", false},
		{"CONNECT", "", false},
		{"POST", "abc", true},
		{"PATCH", "abc", true},
	}
	for _, tt := range tests {
		t.Run(tt.method+"/"+tt.key, func(t *testing.T) {
			req, _ := http.NewRequest(tt.method, "http://example.com", http.NoBody)
			if tt.key != "" {
				req.Header.Set("Idempotency-Key", tt.key)
			}
			if got := Idempotent(req); got != tt.want {
				t.Errorf("Idempotent(%s, key=%q) = %v, want %v", tt.method, tt.key, got, tt.want)
			}
		})
	}
}

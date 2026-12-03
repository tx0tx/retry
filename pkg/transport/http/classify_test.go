package httpretry_test

import (
	"math"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/tx0tx/retry/pkg/failure"
	httpretry "github.com/tx0tx/retry/pkg/transport/http"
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
		{"seconds above the cap", "99999999", httpretry.MaxRetryAfter, true},
		{"seconds overflowing int64", "99999999999999999999999999", httpretry.MaxRetryAfter, true},
		{"date above the cap", epoch.Add(48 * time.Hour).Format(http.TimeFormat), httpretry.MaxRetryAfter, true},
		{"negative", "-5", 0, false},
		{"fraction", "1.5", 0, false},
		{"empty", "", 0, false},
		{"garbage", "soon", 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := httpretry.RetryAfter(tt.value, epoch)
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
		d, ok := httpretry.RetryAfter(value, epoch)
		if d < 0 || d > httpretry.MaxRetryAfter {
			t.Fatalf("RetryAfter(%q) = %v, outside [0, %v]", value, d, httpretry.MaxRetryAfter)
		}
		if !ok && d != 0 {
			t.Fatalf("RetryAfter(%q) = %v with ok=false", value, d)
		}
	})
}

func TestStatusAdviceMapsStatusesToClasses(t *testing.T) {
	tests := []struct {
		code       int
		retryAfter string
		want       failure.Advice
	}{
		{200, "", failure.Advice{}},
		{404, "", failure.Advice{}},
		{501, "", failure.Advice{}},
		{408, "", failure.Advice{Class: failure.ClassTransient}},
		{500, "", failure.Advice{Class: failure.ClassTransient}},
		{502, "", failure.Advice{Class: failure.ClassTransient}},
		{504, "", failure.Advice{Class: failure.ClassTransient}},
		{429, "", failure.Advice{Class: failure.ClassThrottled}},
		{503, "", failure.Advice{Class: failure.ClassThrottled}},
		{429, "5", failure.Advice{Class: failure.ClassThrottled, After: 5 * time.Second}},
		{503, "5", failure.Advice{Class: failure.ClassThrottled, After: 5 * time.Second}},
		{502, "1", failure.Advice{Class: failure.ClassTransient, After: time.Second}},
		{503, "-3", failure.Advice{Class: failure.ClassThrottled}},
		{200, "5", failure.Advice{}},
	}
	for _, tt := range tests {
		t.Run(strconv.Itoa(tt.code)+"/"+tt.retryAfter, func(t *testing.T) {
			resp := &http.Response{StatusCode: tt.code, Header: http.Header{}}
			if tt.retryAfter != "" {
				resp.Header.Set("Retry-After", tt.retryAfter)
			}
			if got := httpretry.StatusAdvice(resp, epoch); got != tt.want {
				t.Errorf("StatusAdvice = %+v, want %+v", got, tt.want)
			}
		})
	}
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
			if got := httpretry.Idempotent(req); got != tt.want {
				t.Errorf("Idempotent(%s, key=%q) = %v, want %v", tt.method, tt.key, got, tt.want)
			}
		})
	}
}

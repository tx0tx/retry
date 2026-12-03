package retryhttp

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/tx0tx/retry/internal/failure"
)

// MaxRetryAfter caps the delay RetryAfter reports. A server asking for longer is not a transient failure a
// caller can wait out; the retry stage stops on a hint above its own limit (30s by default), so the cap only
// keeps the arithmetic safe.
const MaxRetryAfter = time.Hour

// StatusError is the error an attempt reports for a response whose status says "try again later". The
// response itself stays with the Transport, which hands it to the caller when retrying stops.
type StatusError struct {
	StatusCode int
	Status     string // as in http.Response.Status, for example "503 Service Unavailable"
	advice     failure.Advice
}

// Error implements error.
func (e *StatusError) Error() string { return "http: " + e.Status }

// RetryAdvice implements failure.Adviser, so the default classifier honors it.
func (e *StatusError) RetryAdvice() failure.Advice { return e.advice }

// RetryAfter parses a Retry-After value per RFC 9110 section 10.2.3: a non-negative number of seconds or an
// HTTP-date, which is measured against now. The result is never negative and never above MaxRetryAfter; a
// date in the past is zero. A value that is neither (negative, empty, garbage) reports false, and the caller
// should fall back to its own backoff.
func RetryAfter(value string, now time.Time) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	if isDigits(value) {
		var secs int64
		for _, c := range value {
			secs = secs*10 + int64(c-'0')
			if secs > int64(MaxRetryAfter/time.Second) {
				return MaxRetryAfter, true
			}
		}
		return time.Duration(secs) * time.Second, true
	}
	t, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}
	return min(max(t.Sub(now), 0), MaxRetryAfter), true
}

func isDigits(s string) bool {
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// StatusAdvice classifies a response by its status. 429 and 503 are Throttled, 408, 500, 502 and 504 are
// Transient, everything else is Unknown, meaning the response is a result and not a failure. A Retry-After
// header on a retryable status becomes Advice.After (at least, not exact). It does not look at the method;
// the Transport does that.
func StatusAdvice(resp *http.Response, now time.Time) failure.Advice {
	var adv failure.Advice
	switch resp.StatusCode {
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		adv.Class = failure.ClassThrottled
	case http.StatusRequestTimeout, http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusGatewayTimeout:
		adv.Class = failure.ClassTransient
	default:
		return failure.Advice{}
	}
	if d, ok := RetryAfter(resp.Header.Get("Retry-After"), now); ok {
		adv.After = d
	}
	return adv
}

// Idempotent reports whether req may be repeated safely: GET, HEAD, OPTIONS, TRACE, PUT and DELETE are
// idempotent by definition (RFC 9110 section 9.2.2); any other method only when the request carries an
// Idempotency-Key header.
func Idempotent(req *http.Request) bool {
	switch req.Method {
	case "", http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace, http.MethodPut,
		http.MethodDelete:
		return true
	}
	return req.Header.Get("Idempotency-Key") != ""
}

func newStatusError(resp *http.Response, adv failure.Advice) *StatusError {
	return &StatusError{StatusCode: resp.StatusCode, Status: statusText(resp), advice: adv}
}

func statusText(resp *http.Response) string {
	if resp.Status != "" {
		return resp.Status
	}
	return fmt.Sprintf("%d %s", resp.StatusCode, http.StatusText(resp.StatusCode))
}

package retryhttp

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/tx0tx/retry/pkg/retry"
)

// maxRetryAfter caps the delay RetryAfter reports. A server asking for longer is not a transient failure a
// caller can wait out; the retry stops on a hint above its own limit (30s), so the cap only keeps the
// arithmetic safe.
const maxRetryAfter = time.Hour

// statusError is the error an attempt reports for a response whose status says "try again later". The
// response itself stays with the Transport, which hands it to the caller when retrying stops.
type statusError struct {
	code   int
	status string // as in http.Response.Status, for example "503 Service Unavailable"
}

// Error implements error.
func (e *statusError) Error() string { return "http: " + e.status }

// RetryAfter parses a Retry-After value per RFC 9110 section 10.2.3: a non-negative number of seconds or an
// HTTP-date, which is measured against now. The result is never negative and never above maxRetryAfter; a
// date in the past is zero, and anything above an hour is an hour. A value that is neither (negative, empty,
// garbage) reports false, and the caller should fall back to its own backoff. Use it to honor Retry-After in
// an operation of your own: retry.After(err, d).
func RetryAfter(value string, now time.Time) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	if isDigits(value) {
		var secs int64
		for _, c := range value {
			secs = secs*10 + int64(c-'0')
			if secs > int64(maxRetryAfter/time.Second) {
				return maxRetryAfter, true
			}
		}
		return time.Duration(secs) * time.Second, true
	}
	t, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}
	return min(max(t.Sub(now), 0), maxRetryAfter), true
}

func isDigits(s string) bool {
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// retryableStatus returns the error for a response whose status says "try again later", or nil when the
// response is a result and not a failure. 429 and 503 mean the server is shedding load and 408, 500, 502 and
// 504 are transient; a Retry-After header becomes a floor on the wait. It does not look at the method; the
// transport does that.
func retryableStatus(resp *http.Response, now time.Time) error {
	err := &statusError{code: resp.StatusCode, status: statusText(resp)}
	d, hinted := RetryAfter(resp.Header.Get("Retry-After"), now)
	switch resp.StatusCode {
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		return retry.After(err, d) // marks load shedding, with the hint if there is one
	case http.StatusRequestTimeout, http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusGatewayTimeout:
		if hinted {
			return retry.After(err, d)
		}
		return err
	}
	return nil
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

func statusText(resp *http.Response) string {
	if resp.Status != "" {
		return resp.Status
	}
	return fmt.Sprintf("%d %s", resp.StatusCode, http.StatusText(resp.StatusCode))
}

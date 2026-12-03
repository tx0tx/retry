// Package retryhttp runs net/http client requests through a retry.Policy. Transport returns an
// http.RoundTripper: install it as the Transport of an http.Client and every request gets the policy's
// retries, budget, breaker and bulkhead.
//
// Safety rules, because repeating a request is not free:
//   - GET, HEAD, OPTIONS, TRACE, PUT and DELETE may be repeated; POST, PATCH and other methods only with an
//     Idempotency-Key header (see Idempotent, WithIdempotent).
//   - A request with a body is repeated only when http.Request.GetBody is set (http.NewRequest sets it for
//     bytes.Buffer, bytes.Reader and strings.Reader bodies).
//   - 408, 429, 500, 502, 503 and 504 are failures to retry; Retry-After, in seconds or as an HTTP-date, is
//     honored as a floor on the wait (see RetryAfter). Network errors are retried, except certificate
//     verification failures, which no retry can fix.
//   - When retrying stops on a retryable status, the caller gets that last response, unread, with a nil
//     error, as with a plain client. Responses of discarded attempts are drained and closed.
//
// A per-attempt timeout (retry.Timeout) cancels the attempt's context when the attempt returns, which is when the
// response headers arrive; it therefore also cuts the response body short. Bound whole requests with the
// request context or http.Client.Timeout instead.
package retryhttp

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/tx0tx/retry/pkg/retry"
)

// drainLimit bounds how much of a discarded response is read so the connection can be reused.
const drainLimit = 4 << 10

// transport is an http.RoundTripper that sends requests through a policy. It is safe for concurrent use.
type transport struct {
	base       http.RoundTripper
	api        *retry.Policy
	idempotent func(*http.Request) bool
	header     string
	now        func() time.Time
}

// Option configures a Transport.
type Option func(*transport)

// WithIdempotent replaces the rule that decides whether a request may be repeated. The default is Idempotent.
func WithIdempotent(f func(*http.Request) bool) Option {
	return func(t *transport) { t.idempotent = f }
}

// WithAttemptHeader names the request header that carries the number of earlier attempts on a repeated
// request. The default is "X-Retry-Attempt"; an empty name sends nothing.
func WithAttemptHeader(name string) Option { return func(t *transport) { t.header = name } }

// Transport returns an http.RoundTripper that sends requests through base, http.DefaultTransport when nil,
// inside api. Install it as the Transport of an http.Client. It panics if api is nil.
func Transport(api *retry.Policy, base http.RoundTripper, opts ...Option) http.RoundTripper {
	if api == nil {
		panic("retryhttp.Transport: nil Policy")
	}
	if base == nil {
		base = http.DefaultTransport
	}
	t := &transport{base: base, api: api, idempotent: Idempotent, header: "X-Retry-Attempt", now: time.Now}
	for _, o := range opts {
		o(t)
	}
	return t
}

// result collects what the attempts produced. Attempts can run concurrently (hedging), so it is locked.
type result struct {
	mu      sync.Mutex
	started int
	ok      *http.Response // first successful response
	held    *http.Response // latest failed response, kept unread in case it is the final answer
}

func (r *result) begin() {
	r.mu.Lock()
	r.started++
	held := r.held
	r.held = nil
	r.mu.Unlock()
	discard(held)
}

func (r *result) succeed(resp *http.Response) {
	r.mu.Lock()
	if r.ok != nil {
		r.mu.Unlock()
		discard(resp) // a slower concurrent attempt also succeeded
		return
	}
	r.ok = resp
	held := r.held
	r.held = nil
	r.mu.Unlock()
	discard(held)
}

func (r *result) fail(resp *http.Response) {
	r.mu.Lock()
	old := r.held
	r.held = resp
	r.mu.Unlock()
	discard(old)
}

func discard(resp *http.Response) {
	if resp == nil || resp.Body == nil {
		return
	}
	_, _ = io.CopyN(io.Discard, resp.Body, drainLimit) //nolint:errcheck // best effort: the body is closed either way
	_ = resp.Body.Close()
}

// RoundTrip implements http.RoundTripper.
func (t *transport) RoundTrip(req *http.Request) (*http.Response, error) {
	repeatable := t.idempotent(req) && (req.Body == nil || req.Body == http.NoBody || req.GetBody != nil)
	var res result
	err := t.api.RunAttempt(req.Context(), func(ctx context.Context, a retry.Attempt) error {
		res.begin()
		return t.attempt(ctx, req, a, repeatable, &res)
	})

	res.mu.Lock()
	defer res.mu.Unlock()
	if res.started == 0 && req.Body != nil {
		_ = req.Body.Close() // a stage refused the call; RoundTrip must still close the body
	}
	if res.ok != nil {
		discard(res.held)
		return res.ok, nil
	}
	if res.held != nil && req.Context().Err() == nil {
		return res.held, nil
	}
	discard(res.held)
	if err == nil { // cannot happen: success always stores a response
		err = fmt.Errorf("httpretry: no response: %w", context.Cause(req.Context()))
	}
	return nil, err
}

func (t *transport) attempt(ctx context.Context, req *http.Request, a retry.Attempt, repeatable bool, res *result) error {
	out, err := t.prepare(ctx, req, a)
	if err != nil {
		return retry.Permanent(err)
	}
	resp, err := t.base.RoundTrip(out) //nolint:bodyclose // closed by discard, or handed to the caller
	if err != nil {
		if !repeatable || unfixable(err) {
			return retry.Permanent(err)
		}
		return err //nolint:wrapcheck // the base transport's error is what callers match on
	}
	statusErr := retryableStatus(resp, t.now())
	if statusErr == nil {
		res.succeed(resp)
		return nil
	}
	res.fail(resp)
	if !repeatable {
		return retry.Permanent(statusErr)
	}
	return statusErr
}

// prepare builds the request for one attempt without touching the caller's: a copy bound to ctx, with a
// fresh body and the attempt header on a repeat.
func (t *transport) prepare(ctx context.Context, req *http.Request, a retry.Attempt) (*http.Request, error) {
	if a.Retry == 0 && ctx == req.Context() {
		return req, nil
	}
	out := req.WithContext(ctx)
	if a.Retry == 0 {
		return out, nil
	}
	if req.GetBody != nil {
		body, err := req.GetBody()
		if err != nil {
			return nil, fmt.Errorf("httpretry: replay request body: %w", err)
		}
		out.Body = body
	}
	if t.header != "" {
		out.Header = req.Header.Clone()
		if out.Header == nil {
			out.Header = http.Header{}
		}
		out.Header.Set(t.header, strconv.Itoa(a.Retry))
	}
	return out, nil
}

// unfixable reports whether err is one that no retry can fix: the server's certificate did not verify.
func unfixable(err error) bool {
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return true
	}
	_, ok := errors.AsType[x509.UnknownAuthorityError](err)
	return ok
}

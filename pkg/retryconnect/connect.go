// Package connectretry runs Connect (connectrpc.com/connect/v2) client calls through a resilience pipeline
// with a connect.ClientInterceptor.
//
// A Connect client interceptor wraps the opening of a stream, not the whole call, so to repeat a call the
// interceptor returns a stream of its own. It holds the single request message back until the response is
// read, then runs open, send, and the first receive as one attempt of the policy. That makes retry
// available for unary and server-streaming procedures, which have exactly one request message, and
// repeating stops once the first response message has been delivered: a stream the caller has started
// reading is never replayed. Client-streaming and bidirectional procedures are not repeated; only the
// opening of the stream goes through the policy.
//
// Classification:
//   - Only codes in the retryable set are repeated; the default is unavailable. Change it with
//     WithRetryableCodes. Every other code, and any error from the caller's own context, is permanent.
//   - Retry-After on the response (headers or trailers), in seconds or as an HTTP-date, is a floor on the
//     wait. grpc-retry-pushback-ms (gRPC protocol) is the exact wait: a non-negative integer, or, if negative
//     or unparseable, no retry (gRFC A6).
//   - Repeated attempts carry the number of earlier attempts in a request header (WithAttemptHeader).
//
// Because the interceptor needs the context after the opening call returns, a per-attempt timeout
// (retry.Timeout) that cancels the attempt context on return also cuts the response short. Bound calls with
// the call context, and leave retry.Timeout off policies used here.
package retryconnect

import (
	"context"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/pkg/retry"
	"github.com/tx0tx/retry/pkg/retryhttp"
)

// Header names the interceptor reads from the response.
const (
	PushbackKey   = "grpc-retry-pushback-ms"
	RetryAfterKey = "Retry-After"
)

// maxPushback caps a pushback delay; a server asking for longer is not a transient failure.
const maxPushback = time.Hour

type config struct {
	retryable []connect.Code
	header    string
}

// Option configures the interceptor.
type Option func(*config)

// WithRetryableCodes sets which codes are repeated, replacing the default of unavailable.
func WithRetryableCodes(c ...connect.Code) Option {
	return func(cfg *config) { cfg.retryable = slices.Clone(c) }
}

// WithAttemptHeader names the request header that carries the number of earlier attempts on a repeated call.
// The default is "X-Retry-Attempt"; an empty name sends nothing.
func WithAttemptHeader(name string) Option { return func(cfg *config) { cfg.header = name } }

// Interceptor returns an interceptor that runs calls through api. Install it with connect.WithInterceptors
// or connect.NewClient. It panics if api is nil.
func Interceptor(api *retry.Policy, opts ...Option) connect.ClientInterceptor {
	if api == nil {
		panic("retryconnect: nil Policy")
	}
	cfg := config{retryable: []connect.Code{connect.CodeUnavailable}, header: "X-Retry-Attempt"}
	for _, o := range opts {
		o(&cfg)
	}
	return func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			if spec.StreamType == connect.StreamTypeUnary || spec.StreamType == connect.StreamTypeServer {
				callCtx, cancel := context.WithCancel(ctx)
				return &stream{cfg: &cfg, api: api, next: next, ctx: callCtx, cancel: cancel, spec: spec}, nil
			}
			var s connect.ClientStream
			err := api.RunAttempt(ctx, func(ctx context.Context, a retry.Attempt) error {
				cfg.prepare(ctx, a)
				var err error
				if s, err = next(ctx, spec); err != nil {
					return cfg.judge(ctx, err)
				}
				return nil
			})
			if err != nil {
				return nil, err
			}
			return s, nil
		}
	}
}

var errStreamClosed = connect.NewError(connect.CodeCanceled, "stream closed")

// stream is the client stream of a unary or server-streaming call. Nothing is sent until the first Receive.
type stream struct {
	cfg    *config
	api    *retry.Policy
	next   connect.ClientFunc
	ctx    context.Context //nolint:containedctx // the stream's lifetime is the call's
	cancel context.CancelFunc
	spec   connect.Spec

	mu     sync.Mutex
	req    any
	sent   bool
	cur    connect.ClientStream
	closed bool
}

func (s *stream) SendHeaders() error { return nil }

func (s *stream) Send(msg any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sent {
		return connect.Errorf(connect.CodeInternal, "second request message on a %s procedure", s.spec.StreamType)
	}
	s.req, s.sent = msg, true
	return nil
}

func (s *stream) CloseSend() error { return nil }

func (s *stream) Receive(msg any) error {
	s.mu.Lock()
	cur, closed := s.cur, s.closed
	s.mu.Unlock()
	switch {
	case cur != nil:
		return cur.Receive(msg) //nolint:wrapcheck // the transport's error is what callers match on
	case closed:
		return errStreamClosed //nolint:wrapcheck // a Connect error, built here
	}
	return s.first(msg)
}

// first runs the attempts and keeps the stream of the one that delivered the first response.
func (s *stream) first(msg any) error {
	var (
		cur    connect.ClientStream
		recvEr error
	)
	err := s.api.RunAttempt(s.ctx, func(ctx context.Context, a retry.Attempt) error {
		s.cfg.prepare(ctx, a)
		st, err := s.next(ctx, s.spec)
		if err != nil {
			return s.cfg.judge(ctx, err)
		}
		s.mu.Lock()
		req, sent := s.req, s.sent
		s.mu.Unlock()
		if sent {
			if err = st.Send(req); err != nil {
				_ = st.Close()
				return s.cfg.judge(ctx, err)
			}
		}
		if err = st.CloseSend(); err != nil {
			_ = st.Close()
			return s.cfg.judge(ctx, err)
		}
		if err = st.Receive(msg); err != nil && !errors.Is(err, io.EOF) {
			_ = st.Close()
			return s.cfg.judge(ctx, err)
		}
		cur, recvEr = st, err // err is nil or io.EOF: the stream ended cleanly
		return nil
	})
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = cur.Close()
		return errStreamClosed //nolint:wrapcheck // a Connect error, built here
	}
	s.cur = cur
	s.mu.Unlock()
	return recvEr
}

func (s *stream) Close() error {
	s.mu.Lock()
	s.closed = true
	cur := s.cur
	s.mu.Unlock()
	s.cancel()
	if cur != nil {
		return cur.Close() //nolint:wrapcheck // the transport's error is what callers match on
	}
	return nil
}

// prepare readies the call info for an attempt: the attempt header on a repeat, and no response metadata
// left over from the attempt before.
func (cfg *config) prepare(ctx context.Context, a retry.Attempt) {
	info, ok := connect.CallInfoForClientContext(ctx)
	if !ok {
		return
	}
	for _, h := range []*connect.Header{info.ResponseHeader(), info.ResponseTrailer()} {
		h.Delete(PushbackKey)
		h.Delete(RetryAfterKey)
	}
	if cfg.header != "" && a.Retry > 0 {
		info.RequestHeader().Set(cfg.header, strconv.Itoa(a.Retry))
	}
}

// advised carries the advice with the call's error. Unwrap keeps connect.CodeOf and errors.Is working.
type advised struct {
	err error
	adv failure.Advice
}

func (a *advised) Error() string               { return a.err.Error() }
func (a *advised) Unwrap() error               { return a.err }
func (a *advised) RetryAdvice() failure.Advice { return a.adv }

// judge turns the outcome of one attempt into the error the pipeline sees.
func (cfg *config) judge(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		// The attempt's context ended: a per-attempt timeout may be repeated, anything else is the caller giving up.
		adv := failure.Advice{Class: failure.ClassPermanent}
		if errors.Is(context.Cause(ctx), failure.ErrAttemptTimeout) {
			adv.Class = failure.ClassTransient
		}
		return &advised{err: err, adv: adv}
	}
	info, _ := connect.CallInfoForClientContext(ctx)
	return &advised{err: err, adv: classify(err, info, cfg.retryable...)}
}

// classify advises on a failed call. info is the call's CallInfo, which holds the response headers and
// trailers the delay hints come from; it may be nil. The rules are in the package documentation.
func classify(err error, info *connect.CallInfo, retryable ...connect.Code) failure.Advice {
	if err == nil {
		return failure.Advice{}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return failure.Advice{Class: failure.ClassPermanent}
	}
	if _, ok := errors.AsType[*connect.Error](err); !ok {
		return failure.Advice{Class: failure.ClassTransient}
	}
	if !slices.Contains(retryable, connect.CodeOf(err)) {
		return failure.Advice{Class: failure.ClassPermanent}
	}
	if info == nil {
		return failure.Advice{Class: failure.ClassTransient}
	}
	if v, ok := lookup(info, PushbackKey); ok {
		d, valid := parsePushback(v)
		if !valid {
			return failure.Advice{Class: failure.ClassPermanent}
		}
		return failure.Advice{Class: failure.ClassThrottled, After: d, Exact: true}
	}
	if v, ok := lookup(info, RetryAfterKey); ok {
		if d, valid := retryhttp.RetryAfter(v, time.Now()); valid {
			return failure.Advice{Class: failure.ClassThrottled, After: d}
		}
	}
	return failure.Advice{Class: failure.ClassTransient}
}

// lookup finds a hint in the response trailers (streams, gRPC) or headers (Connect unary errors).
func lookup(info *connect.CallInfo, key string) (string, bool) {
	for _, h := range []*connect.Header{info.ResponseTrailer(), info.ResponseHeader()} {
		if h.Has(key) {
			return h.Get(key), true
		}
	}
	return "", false
}

// parsePushback is the gRFC A6 rule: non-negative milliseconds are the exact delay (at least a nanosecond so
// that zero still reads as "exactly now"); negative or unparseable is "do not retry".
func parsePushback(value string) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	ms, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) && !strings.HasPrefix(value, "-") {
			return maxPushback, true
		}
		return 0, false
	}
	if ms < 0 {
		return 0, false
	}
	if ms >= int64(maxPushback/time.Millisecond) {
		return maxPushback, true
	}
	return max(time.Duration(ms)*time.Millisecond, time.Nanosecond), true
}

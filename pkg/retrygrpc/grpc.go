// Package grpcretry runs gRPC client calls through a resilience pipeline with client interceptors.
//
// Classification follows the gRPC retry design (gRFC A6):
//   - Only status codes in the retryable set are repeated; the default set is UNAVAILABLE, the code a server
//     uses for "I did not do the work, try again". Change it with WithRetryableCodes. Every other status, and
//     any error from the caller's own context, is permanent.
//   - A server can answer a retryable failure with the trailer grpc-retry-pushback-ms. A non-negative integer
//     is the exact delay before the next attempt (the pipeline's backoff is not added); a negative or
//     unparseable value means the server wants no retry, so retrying stops.
//   - Repeated attempts carry grpc-previous-rpc-attempts, the number of earlier attempts.
//
// The stream interceptor repeats only the creation of a stream. Once a stream exists, its messages and its
// failures belong to the caller: replaying a half-consumed stream is not safe without buffering the caller
// has not asked for.
//
// Per-attempt timeouts that cancel the attempt context when the interceptor returns also cancel a stream
// created by it; bound streams with the call context.
package retrygrpc

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
)

// Metadata keys defined by gRFC A6.
const (
	PushbackKey = "grpc-retry-pushback-ms"
	AttemptsKey = "grpc-previous-rpc-attempts"
)

// MaxPushback caps the delay ParsePushback reports; a server asking for longer is not a transient failure.
const MaxPushback = time.Hour

type config struct {
	retryable []codes.Code
}

// Option configures an interceptor.
type Option func(*config)

// WithRetryableCodes sets which status codes are repeated, replacing the default of UNAVAILABLE.
func WithRetryableCodes(c ...codes.Code) Option {
	return func(cfg *config) { cfg.retryable = append([]codes.Code(nil), c...) }
}

func newConfig(opts []Option) config {
	cfg := config{retryable: []codes.Code{codes.Unavailable}}
	for _, o := range opts {
		o(&cfg)
	}
	return cfg
}

// ParsePushback parses a grpc-retry-pushback-ms value. The result is the delay, at least one nanosecond so
// that "retry immediately" (0) still reads as an exact delay, and at most MaxPushback. ok is false for a
// negative or unparseable value, which means the server wants no retry.
func ParsePushback(value string) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	ms, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) && !strings.HasPrefix(value, "-") {
			return MaxPushback, true
		}
		return 0, false
	}
	if ms < 0 {
		return 0, false
	}
	if ms >= int64(MaxPushback/time.Millisecond) {
		return MaxPushback, true
	}
	return max(time.Duration(ms)*time.Millisecond, time.Nanosecond), true
}

// Classify advises on a failed call given the trailers it ended with (nil is fine). It follows the rules
// in the package documentation and is meant for use inside this package's interceptors; it is exported so a
// generated client's own error handling can use the same mapping.
func Classify(err error, trailer metadata.MD, retryable ...codes.Code) failure.Advice {
	if err == nil {
		return failure.Advice{}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return failure.Advice{Class: failure.ClassPermanent}
	}
	st, ok := status.FromError(err)
	if !ok {
		return failure.Default(err)
	}
	if !slices.Contains(retryable, st.Code()) {
		return failure.Advice{Class: failure.ClassPermanent}
	}
	if v := trailer.Get(PushbackKey); len(v) > 0 {
		d, valid := ParsePushback(v[0])
		if !valid {
			return failure.Advice{Class: failure.ClassPermanent}
		}
		return failure.Advice{Class: failure.ClassThrottled, After: d, Exact: true}
	}
	return failure.Advice{Class: failure.ClassTransient}
}

// advised carries the advice with the call's error. Unwrap keeps status.FromError and errors.Is working.
type advised struct {
	err error
	adv failure.Advice
}

func (a *advised) Error() string               { return a.err.Error() }
func (a *advised) Unwrap() error               { return a.err }
func (a *advised) RetryAdvice() failure.Advice { return a.adv }

// judge turns the outcome of one attempt into the error the pipeline sees.
func (cfg config) judge(ctx context.Context, err error, trailer metadata.MD) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		// The attempt's context ended: a per-attempt timeout may be repeated, anything else is the caller giving up.
		adv := failure.Advice{Class: failure.ClassPermanent}
		if errors.Is(context.Cause(ctx), failure.ErrAttemptTimeout) {
			adv.Class = failure.ClassTransient
		}
		return &advised{err: err, adv: adv}
	}
	return &advised{err: err, adv: Classify(err, trailer, cfg.retryable...)}
}

func withAttempt(ctx context.Context, a resilience.Attempt) context.Context {
	if a.Retry == 0 {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, AttemptsKey, strconv.Itoa(a.Retry))
}

// UnaryClientInterceptor runs each unary call through p.
func UnaryClientInterceptor(p *resilience.Pipeline, opts ...Option) grpc.UnaryClientInterceptor {
	cfg := newConfig(opts)
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption,
	) error {
		return p.RunAttempt(ctx, func(ctx context.Context, a resilience.Attempt) error {
			var trailer metadata.MD
			attemptOpts := append(slices.Clip(callOpts), grpc.Trailer(&trailer))
			err := invoker(withAttempt(ctx, a), method, req, reply, cc, attemptOpts...)
			return cfg.judge(ctx, err, trailer)
		})
	}
}

// StreamClientInterceptor runs the creation of each stream through p; see the package documentation.
func StreamClientInterceptor(p *resilience.Pipeline, opts ...Option) grpc.StreamClientInterceptor {
	cfg := newConfig(opts)
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
		streamer grpc.Streamer, callOpts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		var stream grpc.ClientStream
		err := p.RunAttempt(ctx, func(ctx context.Context, a resilience.Attempt) error {
			var trailer metadata.MD
			attemptOpts := append(slices.Clip(callOpts), grpc.Trailer(&trailer))
			s, err := streamer(withAttempt(ctx, a), desc, cc, method, attemptOpts...)
			if err != nil {
				return cfg.judge(ctx, err, trailer)
			}
			stream = s
			return nil
		})
		if err != nil {
			return nil, err
		}
		return stream, nil
	}
}

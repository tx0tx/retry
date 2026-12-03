// Package grpcretry runs gRPC client calls through a resilience pipeline with client interceptors.
//
// Classification follows the gRPC retry design (gRFC A6):
//   - Only status codes in the retryable set are repeated; the default set is UNAVAILABLE, the code a server
//     uses for "I did not do the work, try again". Change it with WithRetryableCodes. Every other status, and
//     any error from the caller's own context, is permanent. An error that is not a gRPC status, such as a
//     failed dial, is repeated.
//   - A server can answer a retryable failure with the trailer grpc-retry-pushback-ms. A non-negative integer
//     is the exact delay before the next attempt (the policy's backoff is not added); a negative or
//     unparseable value means the server wants no retry, so retrying stops.
//   - Repeated attempts carry grpc-previous-rpc-attempts, the number of earlier attempts.
//
// The stream interceptor repeats only the creation of a stream. Once a stream exists, its messages and its
// failures belong to the caller: replaying a half-consumed stream is not safe without buffering the caller
// has not asked for.
//
// A per-attempt timeout (retry.Timeout) cancels the attempt context when the interceptor returns, and with it
// a stream created by the interceptor; bound streams with the call context, and leave retry.Timeout off
// policies used for streams.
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
	"github.com/tx0tx/retry/pkg/retry"
)

// Metadata keys defined by gRFC A6.
const (
	PushbackKey = "grpc-retry-pushback-ms"
	AttemptsKey = "grpc-previous-rpc-attempts"
)

// maxPushback caps the delay parsePushback reports; a server asking for longer is not a transient failure.
const maxPushback = time.Hour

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

// parsePushback parses a grpc-retry-pushback-ms value. The result is the delay, at least one nanosecond so
// that "retry immediately" (0) still reads as an exact delay, and at most maxPushback. ok is false for a
// negative or unparseable value, which means the server wants no retry.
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

// classify advises on a failed call given the trailers it ended with (nil is fine), following the rules in the
// package documentation.
func classify(err error, trailer metadata.MD, retryable ...codes.Code) failure.Advice {
	if err == nil {
		return failure.Advice{}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return failure.Advice{Class: failure.ClassPermanent}
	}
	st, ok := status.FromError(err)
	if !ok {
		return failure.Advice{Class: failure.ClassTransient}
	}
	if !slices.Contains(retryable, st.Code()) {
		return failure.Advice{Class: failure.ClassPermanent}
	}
	if v := trailer.Get(PushbackKey); len(v) > 0 {
		d, valid := parsePushback(v[0])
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
	return &advised{err: err, adv: classify(err, trailer, cfg.retryable...)}
}

func withAttempt(ctx context.Context, a retry.Attempt) context.Context {
	if a.Retry == 0 {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, AttemptsKey, strconv.Itoa(a.Retry))
}

// UnaryClient returns a client interceptor that runs each unary call through api. Install it with
// grpc.WithChainUnaryInterceptor. It panics if api is nil.
func UnaryClient(api *retry.Policy, opts ...Option) grpc.UnaryClientInterceptor {
	mustPolicy(api)
	cfg := newConfig(opts)
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption,
	) error {
		return api.RunAttempt(ctx, func(ctx context.Context, a retry.Attempt) error {
			var trailer metadata.MD
			attemptOpts := append(slices.Clip(callOpts), grpc.Trailer(&trailer))
			err := invoker(withAttempt(ctx, a), method, req, reply, cc, attemptOpts...)
			return cfg.judge(ctx, err, trailer)
		})
	}
}

// StreamClient returns a client interceptor that runs the creation of each stream through api; see the
// package documentation. Install it with grpc.WithChainStreamInterceptor. It panics if api is nil.
func StreamClient(api *retry.Policy, opts ...Option) grpc.StreamClientInterceptor {
	mustPolicy(api)
	cfg := newConfig(opts)
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
		streamer grpc.Streamer, callOpts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		var stream grpc.ClientStream
		err := api.RunAttempt(ctx, func(ctx context.Context, a retry.Attempt) error {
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

func mustPolicy(api *retry.Policy) {
	if api == nil {
		panic("retrygrpc: nil Policy")
	}
}

package retrygrpc_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
	"github.com/tx0tx/retry/pkg/retry"
	grpcretry "github.com/tx0tx/retry/pkg/retrygrpc"
)

func pipeline(t testing.TB, opts ...retry.Option) *resilience.Pipeline {
	t.Helper()
	opts = append([]retry.Option{
		retry.WithBackoff(backoff.Constant(10 * time.Millisecond)),
		retry.WithBudget(budget.Unlimited()),
	}, opts...)
	return resilience.Must(resilience.New(retry.Must(retry.New(opts...))))
}

// step is one scripted attempt of the fake invoker.
type step struct {
	err     error
	trailer metadata.MD
}

// invoker returns scripted results, applies the trailer call option like grpc-go does, and records the
// outgoing attempt metadata of each call.
type invoker struct {
	steps    []step
	attempts []string
	calls    int
}

func (i *invoker) invoke(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, opts ...grpc.CallOption) error {
	md, _ := metadata.FromOutgoingContext(ctx)
	got := ""
	if v := md.Get(grpcretry.AttemptsKey); len(v) > 0 {
		got = v[0]
	}
	i.attempts = append(i.attempts, got)
	s := i.steps[min(i.calls, len(i.steps)-1)]
	i.calls++
	for _, o := range opts {
		if t, ok := o.(grpc.TrailerCallOption); ok {
			*t.TrailerAddr = s.trailer
		}
	}
	return s.err
}

func call(t *testing.T, p *resilience.Pipeline, inv *invoker, opts ...grpcretry.Option) error {
	t.Helper()
	return grpcretry.UnaryClientInterceptor(p, opts...)(t.Context(), "/svc/Method", nil, nil, nil, inv.invoke)
}

var (
	unavailable = status.Error(codes.Unavailable, "down")
	exhausted   = status.Error(codes.ResourceExhausted, "slow down")
)

func pushback(v string) metadata.MD { return metadata.Pairs(grpcretry.PushbackKey, v) }

func TestUnavailableIsRetriedAndSucceeds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inv := &invoker{steps: []step{{err: unavailable}, {err: unavailable}, {}}}
		start := time.Now()
		if err := call(t, pipeline(t), inv); err != nil {
			t.Fatal(err)
		}
		if inv.calls != 3 || time.Since(start) != 20*time.Millisecond {
			t.Errorf("calls=%d waited=%v, want 3 calls and the 2 backoffs", inv.calls, time.Since(start))
		}
	})
}

func TestAttemptMetadataCountsEarlierAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inv := &invoker{steps: []step{{err: unavailable}, {err: unavailable}, {}}}
		if err := call(t, pipeline(t), inv); err != nil {
			t.Fatal(err)
		}
		if got := inv.attempts; len(got) != 3 || got[0] != "" || got[1] != "1" || got[2] != "2" {
			t.Errorf("grpc-previous-rpc-attempts per call = %q, want none, 1, 2", got)
		}
	})
}

func TestPushbackIsTheExactDelayNotAddedToBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Backoff is 10ms; the server says 250ms exactly, for the one retry.
		inv := &invoker{steps: []step{{err: unavailable, trailer: pushback("250")}, {}}}
		start := time.Now()
		if err := call(t, pipeline(t), inv); err != nil {
			t.Fatal(err)
		}
		if got := time.Since(start); got != 250*time.Millisecond {
			t.Errorf("waited %v, want exactly 250ms", got)
		}
	})
}

func TestPushbackZeroRetriesImmediatelyDespiteBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inv := &invoker{steps: []step{{err: unavailable, trailer: pushback("0")}, {}}}
		start := time.Now()
		if err := call(t, pipeline(t), inv); err != nil {
			t.Fatal(err)
		}
		if got := time.Since(start); got > time.Millisecond {
			t.Errorf("waited %v, want an immediate retry", got)
		}
	})
}

func TestNegativeOrUnparseablePushbackStopsRetrying(t *testing.T) {
	for _, v := range []string{"-1", "soon", "", "1.5"} {
		t.Run("pushback "+v, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				inv := &invoker{steps: []step{{err: unavailable, trailer: pushback(v)}, {}}}
				err := call(t, pipeline(t), inv)
				if !errors.Is(err, retry.ErrPermanent) || inv.calls != 1 {
					t.Errorf("err=%v calls=%d, want a permanent stop after 1 call", err, inv.calls)
				}
			})
		})
	}
}

func TestPushbackBeyondTheHintLimitStopsRetrying(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inv := &invoker{steps: []step{{err: unavailable, trailer: pushback("120000")}, {}}}
		err := call(t, pipeline(t), inv)
		if !errors.Is(err, retry.ErrHintTooLong) || inv.calls != 1 {
			t.Errorf("err=%v calls=%d, want ErrHintTooLong after 1 call", err, inv.calls)
		}
	})
}

func TestPushbackIsIgnoredForCodesNotRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inv := &invoker{steps: []step{{err: status.Error(codes.InvalidArgument, "bad"), trailer: pushback("10")}, {}}}
		err := call(t, pipeline(t), inv)
		if !errors.Is(err, retry.ErrPermanent) || inv.calls != 1 {
			t.Errorf("err=%v calls=%d, want a permanent stop after 1 call", err, inv.calls)
		}
	})
}

func TestOnlyRetryableCodesAreRepeated(t *testing.T) {
	tests := []struct {
		code      codes.Code
		wantCalls int
	}{
		{codes.Unavailable, 3},
		{codes.ResourceExhausted, 1},
		{codes.Aborted, 1},
		{codes.DeadlineExceeded, 1},
		{codes.Internal, 1},
		{codes.InvalidArgument, 1},
		{codes.PermissionDenied, 1},
	}
	for _, tt := range tests {
		t.Run(tt.code.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				inv := &invoker{steps: []step{{err: status.Error(tt.code, "x")}}}
				_ = call(t, pipeline(t), inv)
				if inv.calls != tt.wantCalls {
					t.Errorf("calls = %d, want %d", inv.calls, tt.wantCalls)
				}
			})
		})
	}
}

func TestRetryableCodesCanBeReplaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inv := &invoker{steps: []step{{err: exhausted, trailer: pushback("100")}, {}}}
		start := time.Now()
		err := call(t, pipeline(t), inv, grpcretry.WithRetryableCodes(codes.ResourceExhausted))
		if err != nil || inv.calls != 2 || time.Since(start) != 100*time.Millisecond {
			t.Errorf("err=%v calls=%d waited=%v, want success on the second call after 100ms", err, inv.calls, time.Since(start))
		}
		inv = &invoker{steps: []step{{err: unavailable}}}
		_ = call(t, pipeline(t), inv, grpcretry.WithRetryableCodes(codes.ResourceExhausted))
		if inv.calls != 1 {
			t.Errorf("UNAVAILABLE calls = %d, want 1 once it is no longer in the set", inv.calls)
		}
	})
}

func TestStatusSurvivesExhaustion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inv := &invoker{steps: []step{{err: unavailable}}}
		err := call(t, pipeline(t), inv)
		if status.Code(err) != codes.Unavailable {
			t.Errorf("status.Code = %v, want Unavailable through the retry error", status.Code(err))
		}
		if !errors.Is(err, retry.ErrMaxAttempts) {
			t.Errorf("err = %v, want it to say max attempts", err)
		}
	})
}

func TestCallerDeadlineIsNeverRetriedEvenForRetryableCodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		calls := 0
		invoke := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
			calls++
			<-ctx.Done()
			return status.FromContextError(ctx.Err()).Err()
		}
		p := pipeline(t, retry.WithMaxAttempts(5))
		err := grpcretry.UnaryClientInterceptor(p, grpcretry.WithRetryableCodes(codes.DeadlineExceeded))(ctx, "/svc/M", nil, nil, nil, invoke)
		if status.Code(err) != codes.DeadlineExceeded || calls != 1 {
			t.Errorf("err=%v calls=%d, want DeadlineExceeded after 1 call", err, calls)
		}
	})
}

func TestAttemptTimeoutCauseIsRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		stage := attemptTimeout{d: time.Second}
		p := resilience.Must(resilience.New(retry.Must(retry.New(retry.WithBackoff(backoff.Constant(time.Millisecond)), retry.WithBudget(budget.Unlimited()))), stage))
		invoke := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
			calls++
			if calls == 1 {
				<-ctx.Done()
				return status.FromContextError(ctx.Err()).Err()
			}
			return nil
		}
		err := grpcretry.UnaryClientInterceptor(p, grpcretry.WithRetryableCodes(codes.DeadlineExceeded))(t.Context(), "/svc/M", nil, nil, nil, invoke)
		if err != nil || calls != 2 {
			t.Errorf("err=%v calls=%d, want success on the second call after an attempt timeout", err, calls)
		}
	})
}

// attemptTimeout is a minimal per-attempt timeout stage that sets failure.ErrAttemptTimeout as the cause.
type attemptTimeout struct{ d time.Duration }

func (s attemptTimeout) Wrap(next resilience.Op) resilience.Op {
	return func(ctx context.Context, a resilience.Attempt) error {
		ctx, cancel := context.WithTimeoutCause(ctx, s.d, failure.ErrAttemptTimeout)
		defer cancel()
		return next(ctx, a)
	}
}

func (attemptTimeout) Describe() resilience.Description {
	return resilience.Description{Kind: "timeout.attempt"}
}

func TestNonStatusErrorsFallBackToTheDefaultClassifier(t *testing.T) {
	if got := grpcretry.Classify(errors.New("mystery"), nil); got.Class != failure.ClassUnknown {
		t.Errorf("Classify(plain error) = %v, want unknown", got)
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
		{"99999999999", grpcretry.MaxPushback, true},
		{"99999999999999999999999", grpcretry.MaxPushback, true},
		{"-1", 0, false},
		{"-99999999999999999999999", 0, false},
		{"", 0, false},
		{"abc", 0, false},
		{"1e3", 0, false},
	}
	for _, tt := range tests {
		got, ok := grpcretry.ParsePushback(tt.in)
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
		d, ok := grpcretry.ParsePushback(s)
		if d < 0 || d > grpcretry.MaxPushback || (!ok && d != 0) || (ok && d == 0) {
			t.Fatalf("ParsePushback(%q) = (%v, %v)", s, d, ok)
		}
	})
}

func TestStreamCreationIsRetriedAndCarriesAttemptMetadata(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var seen []string
		calls := 0
		streamer := func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
			md, _ := metadata.FromOutgoingContext(ctx)
			seen = append(seen, md.Get(grpcretry.AttemptsKey)...)
			calls++
			if calls < 2 {
				return nil, unavailable
			}
			return nil, nil
		}
		s, err := grpcretry.StreamClientInterceptor(pipeline(t))(t.Context(), &grpc.StreamDesc{}, nil, "/svc/Stream", streamer)
		if err != nil || s != nil {
			t.Fatalf("stream=%v err=%v, want the stream the second attempt returned", s, err)
		}
		if len(seen) != 1 || seen[0] != "1" {
			t.Errorf("metadata seen = %q, want only the repeat to carry 1", seen)
		}
	})
}

func TestStreamCreationFailureThatIsPermanentIsReturned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		streamer := func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
			calls++
			return nil, status.Error(codes.PermissionDenied, "no")
		}
		_, err := grpcretry.StreamClientInterceptor(pipeline(t))(t.Context(), &grpc.StreamDesc{}, nil, "/svc/Stream", streamer)
		if status.Code(err) != codes.PermissionDenied || calls != 1 {
			t.Errorf("err=%v calls=%d, want PermissionDenied after 1", err, calls)
		}
	})
}

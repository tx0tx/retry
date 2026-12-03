package retryconnect_test

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/resilience"
	"github.com/tx0tx/retry/pkg/retry"
	connectretry "github.com/tx0tx/retry/pkg/retryconnect"
)

func pipeline(t testing.TB) *resilience.Pipeline {
	t.Helper()
	return resilience.Must(resilience.New(retry.Must(retry.New(
		retry.WithBackoff(backoff.Constant(10*time.Millisecond)),
		retry.WithBudget(budget.Unlimited()),
	))))
}

// outcome is what one scripted call returns: an error, or messages followed by an error.
type outcome struct {
	openErr  error
	messages []string
	err      error // returned by Receive after the messages; io.EOF if nil
	header   map[string]string
	trailer  map[string]string
}

// fakeTransport serves scripted outcomes and records what the client sent.
type fakeTransport struct {
	script   []outcome
	opens    int
	requests []string
	attempts []string
}

func (f *fakeTransport) NewClientStream(ctx context.Context, _ connect.Spec) (connect.ClientStream, error) {
	info, _ := connect.CallInfoForClientContext(ctx)
	f.attempts = append(f.attempts, info.RequestHeader().Get("X-Retry-Attempt"))
	o := f.script[min(f.opens, len(f.script)-1)]
	f.opens++
	for k, v := range o.header {
		info.ResponseHeader().Set(k, v)
	}
	for k, v := range o.trailer {
		info.ResponseTrailer().Set(k, v)
	}
	if o.openErr != nil {
		return nil, o.openErr
	}
	return &fakeStream{f: f, o: o}, nil
}

type fakeStream struct {
	f      *fakeTransport
	o      outcome
	closed bool
}

func (s *fakeStream) SendHeaders() error { return nil }
func (s *fakeStream) CloseSend() error   { return nil }
func (s *fakeStream) Close() error       { s.closed = true; return nil }
func (s *fakeStream) Send(msg any) error {
	s.f.requests = append(s.f.requests, *msg.(*string))
	return nil
}

func (s *fakeStream) Receive(msg any) error {
	if len(s.o.messages) > 0 {
		*msg.(*string) = s.o.messages[0]
		s.o.messages = s.o.messages[1:]
		return nil
	}
	if s.o.err != nil {
		return s.o.err
	}
	return io.EOF
}

var (
	unary   = connect.Spec{Procedure: "/svc.S/Unary", StreamType: connect.StreamTypeUnary}
	srvStrm = connect.Spec{Procedure: "/svc.S/Server", StreamType: connect.StreamTypeServer}
	unavail = connect.NewError(connect.CodeUnavailable, "down")
)

func client(t *testing.T, f *fakeTransport, p *resilience.Pipeline, opts ...connectretry.Option) *connect.Client {
	t.Helper()
	return connect.NewClient(f, connectretry.ClientInterceptor(p, opts...))
}

func callUnary(t *testing.T, c *connect.Client, req string) (string, error) {
	t.Helper()
	var res string
	err := c.CallUnary(t.Context(), unary, &req, &res)
	return res, err
}

func TestUnaryUnavailableIsRetriedWithTheRequestReplayed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{script: []outcome{{err: unavail}, {err: unavail}, {messages: []string{"pong"}}}}
		start := time.Now()
		res, err := callUnary(t, client(t, f, pipeline(t)), "ping")
		if err != nil || res != "pong" {
			t.Fatalf("got (%q, %v), want (pong, nil)", res, err)
		}
		if len(f.requests) != 3 || f.requests[0] != "ping" || f.requests[2] != "ping" {
			t.Errorf("requests = %q, want the one request replayed on every attempt", f.requests)
		}
		if time.Since(start) != 20*time.Millisecond {
			t.Errorf("waited %v, want 2 backoffs", time.Since(start))
		}
	})
}

func TestAttemptHeaderCountsEarlierAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{script: []outcome{{err: unavail}, {err: unavail}, {messages: []string{"ok"}}}}
		if _, err := callUnary(t, client(t, f, pipeline(t)), "x"); err != nil {
			t.Fatal(err)
		}
		if got := f.attempts; got[0] != "" || got[1] != "1" || got[2] != "2" {
			t.Errorf("X-Retry-Attempt per attempt = %q, want none, 1, 2", got)
		}
	})
}

func TestRetryAfterHeaderIsAFloorOnTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{script: []outcome{
			{err: unavail, header: map[string]string{"Retry-After": "3"}}, {messages: []string{"ok"}},
		}}
		start := time.Now()
		if _, err := callUnary(t, client(t, f, pipeline(t)), "x"); err != nil {
			t.Fatal(err)
		}
		if got := time.Since(start); got != 3*time.Second {
			t.Errorf("waited %v, want 3s (the hint beats the 10ms backoff)", got)
		}
	})
}

func TestPushbackTrailerIsTheExactWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{script: []outcome{
			{err: unavail, trailer: map[string]string{"grpc-retry-pushback-ms": "250"}}, {messages: []string{"ok"}},
		}}
		start := time.Now()
		if _, err := callUnary(t, client(t, f, pipeline(t)), "x"); err != nil {
			t.Fatal(err)
		}
		if got := time.Since(start); got != 250*time.Millisecond {
			t.Errorf("waited %v, want exactly 250ms", got)
		}
	})
}

func TestNegativePushbackStopsRetrying(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{script: []outcome{
			{err: unavail, trailer: map[string]string{"grpc-retry-pushback-ms": "-1"}}, {messages: []string{"ok"}},
		}}
		_, err := callUnary(t, client(t, f, pipeline(t)), "x")
		if !errors.Is(err, retry.ErrPermanent) || f.opens != 1 {
			t.Errorf("err=%v opens=%d, want a permanent stop after 1", err, f.opens)
		}
	})
}

func TestStaleHintsFromAnEarlierAttemptDoNotLeak(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{script: []outcome{
			{err: unavail, header: map[string]string{"Retry-After": "5"}}, {err: unavail}, {messages: []string{"ok"}},
		}}
		start := time.Now()
		if _, err := callUnary(t, client(t, f, pipeline(t)), "x"); err != nil {
			t.Fatal(err)
		}
		if got := time.Since(start); got != 5*time.Second+10*time.Millisecond {
			t.Errorf("waited %v, want 5s then the plain 10ms backoff", got)
		}
	})
}

func TestOnlyRetryableCodesAreRepeated(t *testing.T) {
	tests := []struct {
		code  connect.Code
		calls int
	}{
		{connect.CodeUnavailable, 3},
		{connect.CodeResourceExhausted, 1},
		{connect.CodeAborted, 1},
		{connect.CodeDeadlineExceeded, 1},
		{connect.CodeInternal, 1},
		{connect.CodeInvalidArgument, 1},
		{connect.CodeUnknown, 1},
	}
	for _, tt := range tests {
		t.Run(tt.code.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &fakeTransport{script: []outcome{{err: connect.NewError(tt.code, "x")}}}
				_, err := callUnary(t, client(t, f, pipeline(t)), "x")
				if f.opens != tt.calls {
					t.Errorf("opens = %d, want %d", f.opens, tt.calls)
				}
				if connect.CodeOf(err) != tt.code {
					t.Errorf("CodeOf(err) = %v, want %v through the retry error", connect.CodeOf(err), tt.code)
				}
			})
		})
	}
}

func TestRetryableCodesCanBeReplaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{script: []outcome{{
			err:    connect.NewError(connect.CodeResourceExhausted, "x"),
			header: map[string]string{"Retry-After": "1"},
		}, {messages: []string{"ok"}}}}
		_, err := callUnary(t, client(t, f, pipeline(t), connectretry.WithRetryableCodes(connect.CodeResourceExhausted)), "x")
		if err != nil || f.opens != 2 {
			t.Errorf("err=%v opens=%d, want success on the second open", err, f.opens)
		}
	})
}

func TestOpenFailureIsRetriedToo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{script: []outcome{{openErr: unavail}, {messages: []string{"ok"}}}}
		res, err := callUnary(t, client(t, f, pipeline(t)), "x")
		if err != nil || res != "ok" || f.opens != 2 {
			t.Errorf("got (%q, %v) after %d opens, want ok after 2", res, err, f.opens)
		}
	})
}

func TestCallerDeadlineIsNeverRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{script: []outcome{{err: connect.NewError(connect.CodeDeadlineExceeded, "x").WithCause(context.DeadlineExceeded)}}}
		_, err := callUnary(t, client(t, f, pipeline(t), connectretry.WithRetryableCodes(connect.CodeDeadlineExceeded)), "x")
		if f.opens != 1 || connect.CodeOf(err) != connect.CodeDeadlineExceeded {
			t.Errorf("err=%v opens=%d, want 1 open", err, f.opens)
		}
	})
}

func TestServerStreamRetriesOnlyBeforeTheFirstMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{script: []outcome{{err: unavail}, {messages: []string{"a", "b"}}}}
		c := client(t, f, pipeline(t))
		req := "go"
		s, err := c.CallServerStream(t.Context(), srvStrm, &req)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for {
			var m string
			if err = s.Receive(&m); err != nil {
				if !errors.Is(err, io.EOF) {
					t.Fatal(err)
				}
				break
			}
			got = append(got, m)
		}
		_ = s.Close()
		if len(got) != 2 || got[0] != "a" || f.opens != 2 {
			t.Errorf("got %q after %d opens, want a,b after 2", got, f.opens)
		}
	})
}

func TestServerStreamFailingAfterTheFirstMessageIsNotReplayed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{script: []outcome{{messages: []string{"a"}, err: unavail}, {messages: []string{"a", "b"}}}}
		c := client(t, f, pipeline(t))
		req := "go"
		s, err := c.CallServerStream(t.Context(), srvStrm, &req)
		if err != nil {
			t.Fatal(err)
		}
		var m string
		if err = s.Receive(&m); err != nil || m != "a" {
			t.Fatalf("first Receive = (%q, %v)", m, err)
		}
		if err = s.Receive(&m); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Errorf("second Receive err = %v, want the stream's own UNAVAILABLE, not a replay", err)
		}
		_ = s.Close()
		if f.opens != 1 {
			t.Errorf("opens = %d, want 1: a stream being read is never replayed", f.opens)
		}
	})
}

func TestEmptyServerStreamIsNotAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{script: []outcome{{}}}
		c := client(t, f, pipeline(t))
		req := "go"
		s, err := c.CallServerStream(t.Context(), srvStrm, &req)
		if err != nil {
			t.Fatal(err)
		}
		var m string
		if err = s.Receive(&m); !errors.Is(err, io.EOF) || f.opens != 1 {
			t.Errorf("Receive = %v after %d opens, want EOF after 1", err, f.opens)
		}
		_ = s.Close()
	})
}

func TestClientStreamOpeningGoesThroughThePipelineButMessagesAreNotReplayed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeTransport{script: []outcome{{openErr: unavail}, {}}}
		c := client(t, f, pipeline(t))
		s, err := c.CallClientStream(t.Context(), connect.Spec{Procedure: "/svc.S/Client", StreamType: connect.StreamTypeClient})
		if err != nil || f.opens != 2 {
			t.Fatalf("err=%v opens=%d, want the open retried once", err, f.opens)
		}
		_ = s.Close()
	})
}

func TestSecondRequestMessageOnAUnaryCallIsRefused(t *testing.T) {
	f := &fakeTransport{script: []outcome{{}}}
	c := connect.NewClient(f, connectretry.ClientInterceptor(pipeline(t)))
	s, err := c.CallClientStream(t.Context(), unary)
	if err != nil {
		t.Fatal(err)
	}
	a, b := "1", "2"
	if err = s.Send(&a); err != nil {
		t.Fatal(err)
	}
	if err = s.Send(&b); connect.CodeOf(err) != connect.CodeInternal {
		t.Errorf("second Send err = %v, want INTERNAL", err)
	}
	_ = s.Close()
}

func TestClosingBeforeReceiveMakesNoCall(t *testing.T) {
	f := &fakeTransport{script: []outcome{{}}}
	c := connect.NewClient(f, connectretry.ClientInterceptor(pipeline(t)))
	s, err := c.CallClientStream(t.Context(), unary)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil || f.opens != 0 {
		t.Errorf("Close = %v with %d opens, want nil and none", err, f.opens)
	}
	var m string
	if err = s.Receive(&m); connect.CodeOf(err) != connect.CodeCanceled {
		t.Errorf("Receive after Close = %v, want CANCELED", err)
	}
}

func TestClassifyWithoutCallInfo(t *testing.T) {
	if got := connectretry.Classify(unavail, nil, connect.CodeUnavailable); got.Class != failure.ClassTransient {
		t.Errorf("Classify = %+v, want transient", got)
	}
	if got := connectretry.Classify(errors.New("plain"), nil, connect.CodeUnavailable); got.Class != failure.ClassUnknown {
		t.Errorf("Classify(plain) = %+v, want the default's unknown", got)
	}
	if got := connectretry.Classify(unavail, nil); got.Class != failure.ClassPermanent {
		t.Errorf("Classify with no retryable codes = %+v, want permanent", got)
	}
}

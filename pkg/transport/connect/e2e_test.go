package connectretry_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	connectretry "github.com/tx0tx/retry/pkg/transport/connect"
)

// jsonCodec lets the tests send plain Go values over the real Connect protocol without generated code.
type jsonCodec struct{}

func (jsonCodec) Name() string { return "json" }
func (jsonCodec) MarshalWrite(_ context.Context, dst io.Writer, msg any) error {
	return json.NewEncoder(dst).Encode(msg)
}

func (jsonCodec) UnmarshalRead(_ context.Context, src io.Reader, msg any) error {
	return json.NewDecoder(src).Decode(msg)
}

func TestRetryAfterOverTheConnectProtocolIsHonored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		server := connect.NewServer()
		server.Register(connect.Method{
			Spec: unary,
			Handler: func(ctx context.Context, _ connect.Spec, s connect.ServerStream) error {
				var req string
				if err := s.Receive(&req); err != nil {
					return err
				}
				if calls.Add(1) <= 2 {
					info, _ := connect.CallInfoForServerContext(ctx)
					info.ResponseHeader().Set("Retry-After", "4")
					return connect.NewError(connect.CodeUnavailable, "busy")
				}
				return s.Send(new("hello " + req))
			},
		})
		opts := []connecthttp.Option{connecthttp.WithCodecs(jsonCodec{}), connecthttp.WithSendCodec("json")}
		mux := http.NewServeMux()
		connecthttp.Mount(mux, server, opts...)
		srv := httptest.NewTestServer(t, mux)

		c := connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL, opts...), connectretry.ClientInterceptor(pipeline(t)))
		req, res := "world", ""
		start := time.Now()
		if err := c.CallUnary(t.Context(), unary, &req, &res); err != nil {
			t.Fatal(err)
		}
		if res != "hello world" || calls.Load() != 3 {
			t.Errorf("res=%q after %d calls, want the third call's answer", res, calls.Load())
		}
		if got := time.Since(start); got != 8*time.Second {
			t.Errorf("waited %v, want 4s twice from Retry-After on the wire", got)
		}
	})
}

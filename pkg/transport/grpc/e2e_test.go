package grpcretry_test

import (
	"context"
	"net"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	grpcretry "github.com/tx0tx/retry/pkg/transport/grpc"
)

// flaky is a health server whose Check fails with the scripted errors first, setting the scripted trailers.
type flaky struct {
	grpc_health_v1.UnimplementedHealthServer
	mu       sync.Mutex
	failures []error
	trailers []metadata.MD
	seen     []string
}

func (f *flaky) Check(ctx context.Context, _ *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seen = append(f.seen, firstOf(md.Get(grpcretry.AttemptsKey)))
	n := len(f.seen) - 1
	if n < len(f.failures) {
		_ = grpc.SetTrailer(ctx, f.trailers[n])
		return nil, f.failures[n]
	}
	return &grpc_health_v1.HealthCheckResponse{Status: grpc_health_v1.HealthCheckResponse_SERVING}, nil
}

func firstOf(s []string) string {
	if len(s) == 0 {
		return ""
	}
	return s[0]
}

func dial(t *testing.T, srv *flaky, opts ...grpc.DialOption) grpc_health_v1.HealthClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	s := grpc.NewServer()
	grpc_health_v1.RegisterHealthServer(s, srv)
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)
	opts = append(opts,
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	cc, err := grpc.NewClient("passthrough:///bufnet", opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return grpc_health_v1.NewHealthClient(cc)
}

func TestServerPushbackTrailerReachesTheInterceptorOverTheWire(t *testing.T) {
	srv := &flaky{
		failures: []error{status.Error(codes.Unavailable, "busy"), status.Error(codes.Unavailable, "busy")},
		trailers: []metadata.MD{pushback("2"), pushback("3")},
	}
	c := dial(t, srv, grpc.WithUnaryInterceptor(grpcretry.UnaryClientInterceptor(pipeline(t))))
	resp, err := c.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("Check = (%v, %v), want SERVING after retries", resp, err)
	}
	if got := srv.seen; len(got) != 3 || got[0] != "" || got[1] != "1" || got[2] != "2" {
		t.Errorf("server saw grpc-previous-rpc-attempts %q, want none, 1, 2", got)
	}
}

func TestServerPushbackThatForbidsRetryStopsOverTheWire(t *testing.T) {
	srv := &flaky{
		failures: []error{status.Error(codes.Unavailable, "overloaded")},
		trailers: []metadata.MD{pushback("-1")},
	}
	c := dial(t, srv, grpc.WithUnaryInterceptor(grpcretry.UnaryClientInterceptor(pipeline(t))))
	_, err := c.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{})
	if status.Code(err) != codes.Unavailable || len(srv.seen) != 1 {
		t.Errorf("err=%v after %d calls, want UNAVAILABLE after 1", err, len(srv.seen))
	}
}

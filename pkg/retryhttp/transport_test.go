package retryhttp_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/budget"
	"github.com/tx0tx/retry/internal/resilience"
	"github.com/tx0tx/retry/pkg/retry"
	httpretry "github.com/tx0tx/retry/pkg/retryhttp"
)

func newPipeline(t testing.TB, opts ...retry.Option) *resilience.Pipeline {
	t.Helper()
	opts = append([]retry.Option{
		retry.WithBackoff(backoff.Constant(10 * time.Millisecond)),
		retry.WithBudget(budget.Unlimited()),
	}, opts...)
	p, err := resilience.New(retry.Must(retry.New(opts...)))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// script is a server whose Nth response is steps[N-1]; it records what it saw.
type script struct {
	mu     sync.Mutex
	steps  []func(w http.ResponseWriter)
	bodies []string
	heads  []string
}

func (s *script) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	n := len(s.bodies)
	s.bodies = append(s.bodies, string(b))
	s.heads = append(s.heads, r.Header.Get("X-Retry-Attempt"))
	s.mu.Unlock()
	s.steps[min(n, len(s.steps)-1)](w)
}

func (s *script) calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.bodies)
}

func status(code int, headers ...string) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		for i := 0; i+1 < len(headers); i += 2 {
			w.Header().Set(headers[i], headers[i+1])
		}
		w.WriteHeader(code)
		_, _ = io.WriteString(w, "body-"+strconv.Itoa(code))
	}
}

// client returns a client that goes through the retry transport to an in-memory server.
func client(t *testing.T, h http.Handler, p *resilience.Pipeline, opts ...httpretry.Option) (*http.Client, string) {
	t.Helper()
	srv := httptest.NewTestServer(t, h)
	return &http.Client{Transport: httpretry.NewTransport(srv.Client().Transport, p, opts...)}, srv.URL
}

func readBody(t *testing.T, resp *http.Response) string {
	t.Helper()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	return string(b)
}

func TestRetryAfterSecondsIsWaitedOutInVirtualTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{steps: []func(http.ResponseWriter){
			status(503, "Retry-After", "2"), status(429, "Retry-After", "3"), status(200),
		}}
		c, url := client(t, s, newPipeline(t, retry.WithMaxAttempts(3)))
		start := time.Now()
		resp, err := c.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK || s.calls() != 3 {
			t.Fatalf("status %d after %d calls, want 200 after 3", resp.StatusCode, s.calls())
		}
		_ = readBody(t, resp)
		if got := time.Since(start); got != 5*time.Second {
			t.Errorf("waited %v, want 2s+3s from the two Retry-After headers", got)
		}
	})
}

func TestRetryAfterHTTPDateIsRelativeToNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		date := time.Now().Add(4 * time.Second).UTC().Format(http.TimeFormat)
		s := &script{steps: []func(http.ResponseWriter){status(503, "Retry-After", date), status(200)}}
		c, url := client(t, s, newPipeline(t))
		start := time.Now()
		resp, err := c.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		_ = readBody(t, resp)
		if got := time.Since(start); got != 4*time.Second {
			t.Errorf("waited %v, want 4s", got)
		}
	})
}

func TestRetryAfterBeyondTheHintLimitStopsAndReturnsTheResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{steps: []func(http.ResponseWriter){status(503, "Retry-After", "120"), status(200)}}
		c, url := client(t, s, newPipeline(t))
		resp, err := c.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusServiceUnavailable || s.calls() != 1 || readBody(t, resp) != "body-503" {
			t.Errorf("status %d after %d calls; want the unread 503 after 1", resp.StatusCode, s.calls())
		}
	})
}

func TestExhaustedRetriesReturnTheLastResponseUnread(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{steps: []func(http.ResponseWriter){status(500), status(502), status(504)}}
		c, url := client(t, s, newPipeline(t))
		resp, err := c.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusGatewayTimeout || s.calls() != 3 {
			t.Fatalf("status %d after %d calls, want 504 after 3", resp.StatusCode, s.calls())
		}
		if got := readBody(t, resp); got != "body-504" {
			t.Errorf("body = %q, want the last attempt's body", got)
		}
	})
}

func TestStatusesThatAreResultsAreNotRetried(t *testing.T) {
	for _, code := range []int{200, 301, 400, 404, 501} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &script{steps: []func(http.ResponseWriter){status(code), status(200)}}
				c, url := client(t, s, newPipeline(t))
				c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
				resp, err := c.Get(url)
				if err != nil {
					t.Fatal(err)
				}
				_ = readBody(t, resp)
				if resp.StatusCode != code || s.calls() != 1 {
					t.Errorf("status %d after %d calls, want %d after 1", resp.StatusCode, s.calls(), code)
				}
			})
		})
	}
}

func TestPostWithoutIdempotencyKeyIsSentOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{steps: []func(http.ResponseWriter){status(503), status(200)}}
		c, url := client(t, s, newPipeline(t))
		resp, err := c.Post(url, "text/plain", strings.NewReader("x"))
		if err != nil {
			t.Fatal(err)
		}
		_ = readBody(t, resp)
		if resp.StatusCode != http.StatusServiceUnavailable || s.calls() != 1 {
			t.Errorf("status %d after %d calls, want the 503 after 1", resp.StatusCode, s.calls())
		}
	})
}

func TestPostWithIdempotencyKeyIsRetriedWithItsBodyReplayed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{steps: []func(http.ResponseWriter){status(503), status(200)}}
		c, url := client(t, s, newPipeline(t))
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader("payload"))
		req.Header.Set("Idempotency-Key", "k1")
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = readBody(t, resp)
		if resp.StatusCode != http.StatusOK || s.calls() != 2 {
			t.Fatalf("status %d after %d calls, want 200 after 2", resp.StatusCode, s.calls())
		}
		if s.bodies[0] != "payload" || s.bodies[1] != "payload" {
			t.Errorf("bodies = %q, want the payload on both attempts", s.bodies)
		}
	})
}

func TestBodyWithoutGetBodyIsNotRepeated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{steps: []func(http.ResponseWriter){status(503), status(200)}}
		c, url := client(t, s, newPipeline(t))
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPut, url, io.NopCloser(strings.NewReader("once")))
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = readBody(t, resp)
		if resp.StatusCode != http.StatusServiceUnavailable || s.calls() != 1 {
			t.Errorf("status %d after %d calls, want the 503 after 1", resp.StatusCode, s.calls())
		}
	})
}

func TestAttemptHeaderCountsEarlierAttemptsOnRepeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{steps: []func(http.ResponseWriter){status(500), status(500), status(200)}}
		c, url := client(t, s, newPipeline(t))
		resp, err := c.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		_ = readBody(t, resp)
		if got := strings.Join(s.heads, ","); got != ",1,2" {
			t.Errorf("X-Retry-Attempt per call = %q, want none on the first then 1 and 2", got)
		}
	})
}

func TestAttemptHeaderCanBeRenamedOrDisabled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var seen []string
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen = append(seen, r.Header.Get("Retry-Count")+"|"+r.Header.Get("X-Retry-Attempt"))
			w.WriteHeader(http.StatusInternalServerError)
		})
		c, url := client(t, h, newPipeline(t, retry.WithMaxAttempts(2)), httpretry.WithAttemptHeader("Retry-Count"))
		resp, err := c.Get(url)
		if err != nil {
			t.Fatal(err)
		}
		_ = readBody(t, resp)
		if got := strings.Join(seen, ","); got != "|,1|" {
			t.Errorf("headers = %q, want Retry-Count 1 on the repeat only", got)
		}
	})
}

func TestCallerRequestIsNotModified(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{steps: []func(http.ResponseWriter){status(500), status(200)}}
		c, url := client(t, s, newPipeline(t))
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = readBody(t, resp)
		if req.Header.Get("X-Retry-Attempt") != "" {
			t.Error("the caller's request header was modified")
		}
	})
}

func TestCustomIdempotencyRuleOverridesTheDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{steps: []func(http.ResponseWriter){status(503), status(200)}}
		c, url := client(t, s, newPipeline(t), httpretry.WithIdempotent(func(*http.Request) bool { return true }))
		resp, err := c.Post(url, "text/plain", strings.NewReader("x"))
		if err != nil {
			t.Fatal(err)
		}
		_ = readBody(t, resp)
		if resp.StatusCode != http.StatusOK || s.calls() != 2 {
			t.Errorf("status %d after %d calls, want 200 after 2", resp.StatusCode, s.calls())
		}
	})
}

func TestCancelDuringBackoffFailsTheRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{steps: []func(http.ResponseWriter){status(503, "Retry-After", "10"), status(200)}}
		c, url := client(t, s, newPipeline(t))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		time.AfterFunc(3*time.Second, cancel)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
		resp, err := c.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			t.Fatalf("got status %d, want an error once the context is canceled", resp.StatusCode)
		}
		if !errors.Is(err, context.Canceled) || s.calls() != 1 {
			t.Errorf("err = %v after %d calls, want context.Canceled after 1", err, s.calls())
		}
	})
}

func TestDeadlineTooNearForTheWaitReturnsTheResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{steps: []func(http.ResponseWriter){status(503, "Retry-After", "10"), status(200)}}
		c, url := client(t, s, newPipeline(t))
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusServiceUnavailable || s.calls() != 1 || readBody(t, resp) != "body-503" {
			t.Errorf("status %d after %d calls, want the unread 503 after 1: the wait cannot fit the deadline", resp.StatusCode, s.calls())
		}
	})
}

// failingBase returns the scripted errors and then delegates.
type failingBase struct {
	errs  []error
	calls int
	next  http.RoundTripper
}

func (f *failingBase) RoundTrip(r *http.Request) (*http.Response, error) {
	f.calls++
	if f.calls <= len(f.errs) {
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return nil, f.errs[f.calls-1]
	}
	return f.next.RoundTrip(r)
}

func TestConnectionResetIsRetriedForGetButNotForPost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := httptest.NewTestServer(t, &script{steps: []func(http.ResponseWriter){status(200)}})
		reset := &net.OpError{Op: "read", Err: syscall.ECONNRESET}

		get := &failingBase{errs: []error{reset}, next: srv.Client().Transport}
		c := &http.Client{Transport: httpretry.NewTransport(get, newPipeline(t))}
		resp, err := c.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		_ = readBody(t, resp)
		if get.calls != 2 {
			t.Errorf("GET calls = %d, want 2", get.calls)
		}

		post := &failingBase{errs: []error{reset}, next: srv.Client().Transport}
		c = &http.Client{Transport: httpretry.NewTransport(post, newPipeline(t))}
		if _, err = c.Post(srv.URL, "text/plain", strings.NewReader("x")); !errors.Is(err, syscall.ECONNRESET) {
			t.Errorf("POST err = %v, want the reset", err)
		}
		if post.calls != 1 {
			t.Errorf("POST calls = %d, want 1: the request may have been processed", post.calls)
		}
	})
}

// rejecting is a stage that refuses every call, like an open breaker.
type rejecting struct{}

var errRejected = errors.New("rejected")

func (rejecting) Wrap(resilience.Op) resilience.Op {
	return func(context.Context, resilience.Attempt) error { return errRejected }
}
func (rejecting) Describe() resilience.Description { return resilience.Description{Kind: "reject"} }

type closeSpy struct {
	io.Reader
	closed bool
}

func (c *closeSpy) Close() error { c.closed = true; return nil }

func TestRefusedCallStillClosesTheRequestBody(t *testing.T) {
	p := resilience.Must(resilience.New(rejecting{}))
	tr := httpretry.NewTransport(http.DefaultTransport, p)
	body := &closeSpy{Reader: strings.NewReader("x")}
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodPut, "http://example.com/", body)
	if _, err := tr.RoundTrip(req); !errors.Is(err, errRejected) {
		t.Fatalf("err = %v, want the stage's rejection", err)
	}
	if !body.closed {
		t.Error("request body not closed after a refused call")
	}
}

func TestNilPipelinePanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("NewTransport(nil pipeline) did not panic")
		}
	}()
	httpretry.NewTransport(nil, nil)
}

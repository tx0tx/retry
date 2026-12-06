# retry

[![Go Reference](https://pkg.go.dev/badge/github.com/tx0tx/retry.svg)](https://pkg.go.dev/github.com/tx0tx/retry/pkg/retry)
[![ci](https://github.com/tx0tx/retry/actions/workflows/ci.yml/badge.svg)](https://github.com/tx0tx/retry/actions/workflows/ci.yml)
[![release](https://img.shields.io/github/v/release/tx0tx/retry?filter=v*&sort=semver)](https://github.com/tx0tx/retry/releases)
[![go](https://img.shields.io/github/go-mod/go-version/tx0tx/retry)](go.mod)
[![license](https://img.shields.io/github/license/tx0tx/retry)](LICENSE)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/tx0tx/retry/badge)](https://scorecard.dev/viewer/?uri=github.com/tx0tx/retry)

Retries for Go that do not make an outage worse: backoff with jitter, a retry budget, and optional circuit
breaking, bulkheads and hedging, behind one small API. The core module imports only the standard library and
requires Go 1.27.

Versions v0.2.2 to v0.4.0 are retracted; v0.5.0 is a ground-up redesign.

## Install

```sh
go get github.com/tx0tx/retry
```

The gRPC, Connect and OpenTelemetry adapters are separate modules so that the core stays free of dependencies:

```sh
go get github.com/tx0tx/retry/pkg/retrygrpc
go get github.com/tx0tx/retry/pkg/retryconnect
go get github.com/tx0tx/retry/pkg/retryotel
```

## Zero configuration

```go
import "github.com/tx0tx/retry/pkg/retry"

user, err := retry.Do(ctx, func(ctx context.Context) (User, error) {
	return client.Get(ctx, id)
})
```

`retry.Do` makes up to 3 attempts with exponential backoff and full jitter, keeps retries to about 10% of calls,
and retries every error except the ending of `ctx` and errors marked with `retry.Permanent(err)`.

`retry.Do` uses one policy for the whole process, so its retry budget is shared by every caller of `retry.Do`.
For each dependency that matters, build a policy once and keep it:

```go
var payments = retry.New(
	retry.Name("payments"),
	retry.Attempts(5),
	retry.Backoff(100*time.Millisecond, 5*time.Second), // exponential, full jitter
	retry.Timeout(2*time.Second),                        // per attempt
	retry.Budget(0.1),                                   // or retry.NoBudget()
	retry.Breaker(retry.FailureRate(0.5, 20)),           // optional
	retry.Bulkhead(64),                                  // optional
)

charge, err := retry.DoWith(ctx, payments, func(ctx context.Context) (Charge, error) { ... })
err = payments.Run(ctx, func(ctx context.Context) error { ... })
```

`retry.New` panics on an invalid option, with a message that names it, the way `regexp.MustCompile` does:
a bad policy is a bug found at startup.

When retrying stops, the error is a `*retry.Exhausted` that wraps the last error, so `errors.Is` and
`errors.As` keep working:

```go
if x, ok := errors.AsType[*retry.Exhausted](err); ok {
	log.Println("gave up after", x.Attempts(), "attempts:", x.Last())
	for n, e := range x.History() { log.Println(n, e) }
}
errors.Is(err, retry.ErrBudget) // also retry.ErrOpen (breaker) and retry.ErrFull (bulkhead)
```

## Recipes

### HTTP client

```go
client := &http.Client{
	Timeout:   10 * time.Second, // bounds the whole request, body included
	Transport: retryhttp.Transport(payments, nil),
}
```

GET, HEAD, PUT, DELETE and friends are repeated; POST and PATCH only with an `Idempotency-Key` header. A request
body is repeated only if `GetBody` is set. 408, 429, 500, 502, 503 and 504 are retried and `Retry-After` is
honored. When retrying stops on such a status, you get the last response with a nil error, as from a plain
client. Do not use `retry.Timeout` with this transport: it cancels the attempt's context when the response
headers arrive and cuts the body short.

### gRPC client

```go
conn, err := grpc.NewClient(target,
	grpc.WithChainUnaryInterceptor(retrygrpc.UnaryClient(payments)),
	grpc.WithChainStreamInterceptor(retrygrpc.StreamClient(payments)))
```

Only `UNAVAILABLE` is retried unless you pass `retrygrpc.WithRetryableCodes(...)`. The `grpc-retry-pushback-ms`
trailer is honored (gRFC A6), and repeated attempts carry `grpc-previous-rpc-attempts`. Streams are retried
only while being created. For Connect, use `retryconnect.Interceptor(payments)`.

### Database transaction

```go
err := retrysql.Tx(ctx, payments, db, nil, func(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance - $1 WHERE id = $2`, amount, id)
	return err
})
```

`retrysql.Tx` repeats the whole transaction on a serialization failure (SQLSTATE 40001) or a deadlock (40P01)
and on nothing else: a unique violation or a failed commit is not retried. The function must be safe to run
again. For queries outside a transaction, `retry.If(retrysql.Retryable)` applies the same rule.

### Breaker and bulkhead for a flaky dependency

```go
var search = retry.New(
	retry.Name("search"),
	retry.Attempts(3),
	retry.Breaker(retry.FailureRate(0.5, 20), retry.OpenFor(15*time.Second)),
	retry.Bulkhead(32, retry.Queue(16), retry.MaxWait(200*time.Millisecond)),
)
```

When half of the last 20 calls fail the breaker opens, and calls fail at once with `retry.ErrOpen` for about
15 seconds, then one probe call decides whether it closes. The bulkhead lets 32 calls run at once, queues 16
more for at most 200ms, and sheds the rest with `retry.ErrFull`. Neither error is retried.

### Hedging an idempotent read

```go
var catalog = retry.New(retry.Idempotent(), retry.Hedge(50*time.Millisecond))
```

If the first attempt has not answered after 50ms a second one starts, the first success wins and the other is
canceled, which cuts tail latency. `retry.Hedge` panics without `retry.Idempotent()`, because the operation then
runs twice at once. Hedges draw on a budget of their own, so they stay near 10% of calls. A hedge multiplies
attempts, and `New` refuses more than 6 per call unless you pass `retry.AllowStacking()`, so
`retry.Attempts(5)` with a hedge needs it.

### Honoring Retry-After

`retryhttp.Transport` does it for you. In an operation of your own, mark the error:

```go
resp, err := retry.DoWith(ctx, api, func(ctx context.Context) (*http.Response, error) {
	resp, err := client.Do(req.WithContext(ctx))
	if err == nil && resp.StatusCode == http.StatusTooManyRequests {
		d, _ := retryhttp.RetryAfter(resp.Header.Get("Retry-After"), time.Now())
		resp.Body.Close()
		return nil, retry.After(errors.New("rate limited"), d)
	}
	return resp, err
})
```

The wait is the larger of the backoff and `d`. A server asking for more than 30 seconds stops the retry.

### Keeping a connection alive

For work that must come back after every failure for the life of the process, use `Forever`: it has no
attempt limit, and a run that lasted `StableAfter` resets the backoff.

```go
err := retry.Forever(ctx, consumer.Run,
	retry.Backoff(time.Second, time.Minute),
	retry.StableAfter(time.Minute),
)
```

It returns when `fn` returns nil, when `fn` returns an error marked `Permanent`, or when `ctx` ends. A hint
from `After` is honored in full, with no 30-second limit.

### Logging and OpenTelemetry

```go
logged := retry.New(retry.Name("payments"), retry.Slog(logger))
traced := retry.New(retry.Name("payments"), retryotel.Observer()) // counters, a histogram and span events
hooked := retry.New(retry.OnRetry(func(e retry.Event) { log.Println(e.Stage, e.Attempt, e.Err) }))
```

`retry.Observe` receives every event (attempts, retries, breaker transitions, rejections, hedges), which is
what the OpenTelemetry observer uses. A call that succeeds at the first attempt logs nothing.

## How it decides to retry

An attempt that fails is retried unless one of these holds:

- the error is marked `retry.Permanent(err)`, or `retry.If` says no (`If` replaces "retry everything");
- the caller's context has ended, or the wait would run past its deadline;
- the attempts are used up (3 by default, 10 at most);
- the retry budget refuses (`retry.ErrBudget`);
- a server asked for a wait above 30 seconds (`retry.After`);
- a circuit breaker is open (`retry.ErrOpen`) or a bulkhead is full (`retry.ErrFull`).

The budget is the guard against retry storms. Every call earns a tenth of a retry token, a retry costs one,
and the bucket starts with 10, so retries stay near 10% of calls however badly the dependency fails. The
budget belongs to the policy: that is why you keep one policy per dependency and why `retry.Do`, which shares
one, is for scripts and tests.

The stages of one policy never multiply each other: the worst case of retry and hedge together is capped at 6
attempts per call. Retries inside retries multiply as well, so retry at one layer. A policy called from inside
the operation of another is not detected; give the inner one `retry.Attempts(1)`, or leave retrying to the
adapter at the edge (HTTP, gRPC) and not the code above it.

An attempt's context is canceled when the attempt returns. With `retry.Timeout`, read what you need from a
response inside the operation.

## Compared with

Measured against `cenkalti/backoff` v5, `failsafe-go` and `sony/gobreaker` v2 in the separate [bench module](bench/README.md)
(`make bench-compare`; Go 1.27.4, Apple M3 Pro):

- Success on the first attempt: 40 ns and no allocation, against 83 ns (backoff) and 286 ns (failsafe-go).
- Two failures then success, no backoff: 148 ns and no allocation, against 1001 ns and 10 (backoff) and 993 ns and 26 (failsafe-go).
- In a 1000-caller outage, a plain retry sends 3000 attempts in every library; the default budget holds `tx0tx/retry` to about 1100.
- Breaker alone: closed 84 ns against `gobreaker`'s 105, parallel 219 against 340, no allocation anywhere. Not better: rejecting an open call is 61 ns against `gobreaker`'s 55, and a retry plus a breaker lets through the same load in all three libraries.
- Retry-After, "gave up" against the last error, and retry plus breaker take fewer lines here; the bench README has the code side by side.

## API reference

The full reference, with an example for each function, is on
[pkg.go.dev](https://pkg.go.dev/github.com/tx0tx/retry/pkg/retry).

## License

Apache-2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).

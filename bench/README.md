# Comparison with other libraries

A comparison of `tx0tx/retry` with three public libraries, in a separate module so that the root module keeps zero
requires. Where `tx0tx/retry` is not better, the tables say so; the settings were fixed before the runs and not tuned
to win.

| Library | Version | What it is, for this comparison |
| --- | --- | --- |
| [cenkalti/backoff](https://github.com/cenkalti/backoff) | v5.0.3 | retry only: exponential backoff, no breaker, no budget |
| [failsafe-go](https://github.com/failsafe-go/failsafe-go) | v0.9.8 | retry, circuit breaker, retry budget, bulkhead, hedging, and more |
| [sony/gobreaker](https://github.com/sony/gobreaker) | v2.4.0 | circuit breaker only: no retry |

Run it with `make bench-compare` (the module's tests, then the amplification table, then the benchmarks,
`BENCHCOUNT=5` runs each). The module is not part of `make ci`, `make test` or the release; `go.work` ties it to the
root module.

Numbers below: Go 1.27.4, darwin/arm64, Apple M3 Pro (12 cores), `-benchtime=1s -count=5`, median of five. One
machine and one afternoon: read the ratios, not the digits, and rerun it before you quote it.

## 1. Cost of a call (`bench_test.go`)

Zero-delay, deterministic settings, a policy or breaker built once, one call per `b.Loop()` iteration (scenario e
uses `b.RunParallel`, which `b.Loop` has no form of). "n/a" means the library has no such feature.

| Scenario | tx0tx/retry | cenkalti/backoff | failsafe-go | sony/gobreaker |
| --- | --- | --- | --- | --- |
| a. success on the first attempt | **40 ns, 0 allocs** | 83 ns, 3 allocs | 286 ns, 14 allocs | n/a |
| b. 2 failures, then success, no backoff | **148 ns, 0 allocs** | 1001 ns, 10 allocs | 993 ns, 26 allocs | n/a |
| c. breaker closed, hot path | **84 ns, 0 allocs** | n/a | 478 ns, 14 allocs | 105 ns, 0 allocs |
| d. breaker open, rejection | 61 ns, 0 allocs | n/a | 239 ns, 13 allocs | **55 ns, 0 allocs** |
| e. parallel success through a breaker | **219 ns, 0 allocs** | n/a | 674 ns, 14 allocs | 340 ns, 0 allocs |

Where `tx0tx/retry` is not better:

- **d: `gobreaker` is still a little faster at turning a call away** (55 against 61 ns, about 10%; in other runs
  the gap was 52 against 50 ns). Both are allocation-free. A rejected call costs `tx0tx/retry` the monotonic clock
  read, the retry stage's bookkeeping and the breaker's atomic deadline check; `gobreaker` has no retry stage to
  pass through.
- c and e are wins now: the closed breaker admits with one atomic load and takes its lock once per call, and an open
  one rejects from an atomic deadline without the lock. In the parallel run that is a third less than `gobreaker`.
- The `tx0tx/retry` breaker still pays for sitting inside a retry stage; with `Attempts(1)` the stage does little, but
  it is there in c, d and e. That is the price of one object for retry and breaker, and `gobreaker` has no retry.
- A call the breaker rejects on the first attempt returns `retry.ErrOpen` itself, not an `*Exhausted`, because no
  attempt ran; `errors.Is(err, retry.ErrOpen)` works either way.

Caveats about the setup:

- a and b use `retry.NoBackoff()`, the counterpart of `backoff.ZeroBackOff` and failsafe's default of no delay
  (`retry.Backoff` still refuses a zero base). An earlier version of this table used a 1 ns base, whose timer cost
  2 allocations and 300 ns in b.
- b turns the `tx0tx/retry` budget off with `retry.NoBudget()`. With it on, the benchmark would soon run out of
  retries and measure the refusal. The other libraries have no budget in this scenario.
- `backoff.Retry` builds its options and timer on every call, which is its API and is counted in its allocations.
- failsafe-go's executor is built once and reused, as its documentation does.

## 2. Retry amplification in an outage (`amplification_test.go`)

A dependency is down: every attempt fails. 1000 callers each make one call, with up to 3 attempts, backoff of 100 ms
to 1 s with jitter, and, where the library has one, a breaker that trips at 50% failures over at least 20 calls and
stays open for 10 s. The test counts the attempts that reach the dependency. It runs on a fake clock
(`testing/synctest`), so it takes milliseconds and is the same on every machine; goroutine scheduling moves the
counts marked with `~` by a few. "Burst" is every caller at t=0; "spread" is one caller per millisecond. "Fast" attempts
fail at once, "slow" ones after 50 ms (a timeout). With no retries at all the count is 1000.

| Attempts that reached the dependency | burst, fast | spread, fast | burst, slow | spread, slow |
| --- | --- | --- | --- | --- |
| retry only: tx0tx, default budget (10%) | 1109 | 1109 | 1010 | ~1105 |
| retry only: tx0tx, `NoBudget()` | 3000 | 3000 | 3000 | 3000 |
| retry only: cenkalti/backoff | 3000 | 3000 | 3000 | 3000 |
| retry only: failsafe-go | 3000 | 3000 | 3000 | 3000 |
| retry only: failsafe-go, budget 10% | 3000 | 3000 | ~1240 | ~1585 |
| retry + breaker: tx0tx | 20 | 20 | 1000 | ~70 |
| retry + breaker: backoff + gobreaker | 20 | 20 | 1000 | ~100 |
| retry + breaker: failsafe-go | ~21 | 20 | 1000 | ~70 |

What it shows:

- **The budget effect.** Without a budget every library multiplies the load by 3. The `tx0tx/retry` budget holds it
  to about 1.1 in all four situations, because it spends tokens earned by calls: 10% of the calls, plus a burst of 10.
- **failsafe-go's budget is a different thing.** It limits how many retries run at the same time, as a share of the
  calls in flight. When attempts fail at once, a retry has finished before the next one starts, so it never binds
  (3000). When attempts are slow it does bind, but less tightly than a rate budget (1.24 and 1.59). That is a
  design choice, not a bug, and it protects a dependency from concurrent load rather than from the total.
- **A breaker beats any budget**, once it has seen 20 failures, and the three breakers behave alike. What is left
  is the first wave: in "burst, slow" every call is already in flight before any failure is known, and no library can
  do better than 1000.
- Where nothing but a breaker and a retry is set up, `tx0tx/retry` is not better than the other two; it is equal.
  Its advantage is that the budget needs no more than being there by default (`retry.New()` and `retry.Do` have one).

## 3. Ergonomics (`ergonomics.go`)

The caller code for four everyday jobs. Every snippet is in `ergonomics.go` and compiles; `ergonomics_test.go` runs
the Retry-After and gave-up ones. `get` is `func(ctx context.Context) (string, error)`; `fetch` also returns the wait
the server asked for. gobreaker has no retry, so it appears only in the second row, composed with backoff.

<table>
<tr><th></th><th>tx0tx/retry</th><th>cenkalti/backoff</th><th>failsafe-go</th></tr>
<tr><td>Zero-config retry</td>
<td>

```go
retry.Do(ctx, get)
```

3 attempts, jitter, 10% budget.

</td>
<td>

```go
backoff.Retry(ctx, func() (string, error) {
	return get(ctx)
})
```

No limit on tries, only 15 minutes; add `WithMaxTries`.

</td>
<td>

```go
failsafe.With(retrypolicy.NewWithDefaults[string]()).
	WithContext(ctx).
	Get(func() (string, error) { return get(ctx) })
```

3 attempts, no delay, no jitter.

</td></tr>
<tr><td>Retry + breaker</td>
<td>

```go
var api = retry.New(retry.Breaker())

retry.DoWith(ctx, api, get)
```

</td>
<td>

with gobreaker:

```go
var cb = gobreaker.NewCircuitBreaker[string](settings)

backoff.Retry(ctx, func() (string, error) {
	v, err := cb.Execute(func() (string, error) { return get(ctx) })
	if errors.Is(err, gobreaker.ErrOpenState) {
		err = backoff.Permanent(err)
	}
	return v, err
}, backoff.WithMaxTries(3))
```

`settings` needs a `ReadyToTrip` for a failure rate. Without `Permanent`, an open breaker is retried.

</td>
<td>

```go
var (
	cb = circuitbreaker.NewBuilder[string]().
		WithFailureRateThreshold(0.5, 20, 10*time.Second).Build()
	rp = retrypolicy.NewBuilder[string]().
		AbortOnErrors(circuitbreaker.ErrOpen).Build()
)

failsafe.With(rp, cb).WithContext(ctx).
	Get(func() (string, error) { return get(ctx) })
```

Without `AbortOnErrors`, an open breaker is retried.

</td></tr>
<tr><td>Honor Retry-After</td>
<td>

```go
retry.Do(ctx, func(ctx context.Context) (string, error) {
	v, wait, err := fetch(ctx)
	if err != nil && wait > 0 {
		err = retry.After(err, wait)
	}
	return v, err
})
```

Wraps the error; the cause is kept.

</td>
<td>

```go
backoff.Retry(ctx, func() (string, error) {
	v, wait, err := fetch(ctx)
	if err != nil && wait > 0 {
		err = &backoff.RetryAfterError{Duration: wait}
	}
	return v, err
}, backoff.WithMaxTries(3))
```

Replaces the error: the cause is lost.

</td>
<td>

```go
type hintedError struct {
	error
	wait time.Duration
}
// plus Unwrap, and a policy built with
WithDelayFunc(func(e failsafe.ExecutionAttempt[string]) time.Duration {
	if h, ok := errors.AsType[*hintedError](e.LastError()); ok {
		return h.wait
	}
	return -1
})
```

You write the carrier type. For `net/http` alone, `failsafehttp` reads the header for you; so does `retryhttp`.

</td></tr>
<tr><td>Tell "gave up" from the last error</td>
<td>

```go
_, err := retry.Do(ctx, get)
if x, ok := errors.AsType[*retry.Exhausted](err); ok {
	// x.Attempts(), x.Last(), x.History()
}
```

Also `errors.Is(err, retry.ErrBudget)`.

</td>
<td>

```go
n := 0
_, err := backoff.Retry(ctx, func() (string, error) {
	n++
	return get(ctx)
}, backoff.WithMaxTries(3))
gaveUp := err != nil && n == 3
```

The error is the bare last error; you count the calls.

</td>
<td>

```go
_, err := failsafe.With(rp).Get(...)
if x := retrypolicy.AsExceededError(err); x != nil {
	// x.LastError
}
```

Attempts come from an `OnRetriesExceeded` listener on `rp`. `budget.ErrExceeded` is separate.

</td></tr>
</table>

## What was not compared

- Features only one library has: bulkhead, hedging, timeouts, fallbacks, rate limiters, adaptive limiters and caches
  in failsafe-go; the distributed breaker in gobreaker; `retryhttp`, `retrygrpc`, `retryconnect`, `retrysql` and
  `retryotel` in `tx0tx/retry`. failsafe-go has HTTP and gRPC integrations too; they were not measured.
- Breaker semantics are close but not identical (gobreaker counts in a fixed window by default, the other two in a
  rolling one), so the breaker numbers compare cost and the amplification test compares the outcome, not the model.
- Memory under load, tail latency with real timers, and behaviour with many policies at once.
- Anything on a machine other than the one named above.

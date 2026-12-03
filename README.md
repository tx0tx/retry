# retry

[![ci](https://github.com/tx0tx/retry/actions/workflows/ci.yml/badge.svg)](https://github.com/tx0tx/retry/actions/workflows/ci.yml)

Composable resilience for Go: retry with backoff and jitter, a retry budget, circuit breaking, bulkheads with
load shedding and hedging, built as a pipeline of stages. The core module imports only the standard library and
requires Go 1.27.

This is v0.5.0, a ground-up redesign. Versions v0.2.2 to v0.4.0 are retracted.

## Quick start

```go
import (
	"context"
	"time"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/resilience"
	"github.com/tx0tx/retry/pkg/retry"
)

// Build once per dependency at startup and share: the retry budget lives in the stage.
var pipeline = resilience.Must(resilience.New(
	retry.Must(retry.New(
		retry.WithMaxAttempts(3),
		retry.WithBackoff(backoff.Exponential(100*time.Millisecond, 2).Cap(5*time.Second).FullJitter()),
	)),
))

func load(ctx context.Context, id string) (User, error) {
	return pipeline.Do(ctx, func(ctx context.Context) (User, error) {
		return client.Get(ctx, id)
	})
}
```

Safe by default: only errors that say they are retryable are retried (wrap with `failure.Transient`, or
implement `RetryAdvice() failure.Advice`), retries are capped at about 10% of requests, and a retry stage nested
inside another makes a single attempt. When the pipeline gives up it returns a `*retry.Exhausted` with the reason
and a bounded error history:

```go
if x, ok := errors.AsType[*retry.Exhausted](err); ok {
	for n, e := range x.History() { log.Println(n, e) }
}
```

## Packages

| Package | Purpose |
|---|---|
| `pkg/resilience` | `Pipeline`, `Stage`, `Op`, `Attempt`, `Observer` |
| `pkg/retry` | retry stage and the `Exhausted` error |
| `pkg/backoff` | backoff strategies and jitter |
| `pkg/budget` | retry budgets |
| `pkg/breaker` | circuit breaker: jittered open period, exact half-open probing, optional ramp |
| `pkg/bulkhead` | concurrency limit with a bounded FIFO queue and load shedding (`ErrFull`) |
| `pkg/hedge` | hedging, capped at 3 attempts; requires a budget and `Idempotent()`; cancels losers |
| `pkg/failure` | error classification and advice |
| `pkg/observe/slog` | `log/slog` observer (package `slogretry`) |

More documentation will follow.

## License

Apache-2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).

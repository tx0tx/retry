# Changelog

## [0.5.2](https://github.com/tx0tx/retry/compare/v0.5.1...v0.5.2) (2026-12-06)


### Features

* **retry:** add Forever for loops that must keep running ([211868d](https://github.com/tx0tx/retry/commit/211868dc57614ae8eee02be4430a49b10220bee8))

## [0.5.1](https://github.com/tx0tx/retry/compare/v0.5.0...v0.5.1) (2026-12-04)


### Documentation

* add the standard badge row ([7166e8e](https://github.com/tx0tx/retry/commit/7166e8e2d237fe35b595712a322e393d5fe0471a))

## 0.5.0 (2026-12-04)


### ⚠ BREAKING CHANGES

* **retry:** the stage-level API of pkg/retry and every adapter signature changed.
* the stage packages and adapter import paths are removed.

### refactor

* move stage packages to internal and rename adapter packages ([0c663b8](https://github.com/tx0tx/retry/commit/0c663b835cfa2d3e38153af898a2af18978d1727))


### Features

* add failure classification, backoff strategies and retry budgets ([4eec2ca](https://github.com/tx0tx/retry/commit/4eec2ca707c964a0d597d78bf44d417166ccbb3c))
* add retry.NoBackoff for retries with no wait ([e38edac](https://github.com/tx0tx/retry/commit/e38edac9162bca24c56443ba1db364b832daed55))
* add the pipeline and stage model with Run, RunAttempt, Do and the observer hook ([02eb614](https://github.com/tx0tx/retry/commit/02eb614e32c7ef26c08efb0ba6a433dcdb55a75b))
* add the retry stage with budget, advice, deadline awareness and the nesting guard ([f1a144b](https://github.com/tx0tx/retry/commit/f1a144b35acdcecf7757bb1559cae782ea52bc76))
* add the slog observer and placeholders for breaker, bulkhead and hedge ([137fe2c](https://github.com/tx0tx/retry/commit/137fe2cc00383ad14fe6c585736abbf61a31ca4f))
* **breaker:** add the circuit breaker stage with a pure state machine ([91835dc](https://github.com/tx0tx/retry/commit/91835dc3a2b0dc85e0f3d4866c317ac85baf4027))
* **bulkhead:** add the concurrency limiter stage with a bounded FIFO queue ([67e93e8](https://github.com/tx0tx/retry/commit/67e93e82aa09ae27d5993d22bb6579d0d5f999fe))
* **hedge:** add the hedging stage ([ed25703](https://github.com/tx0tx/retry/commit/ed25703bcb18cb77ad8bb85046cdcc35da520d02))
* **observe/otel:** add an OpenTelemetry observer for metrics and span events ([d1c0713](https://github.com/tx0tx/retry/commit/d1c0713038fb6cba7bfa8f8fb6bf22fccbd90a27))
* **retry:** rebuild the caller-facing API around retry.New, Do and Policy ([34fdccd](https://github.com/tx0tx/retry/commit/34fdccdde9fc26dc83b226a9b7f983cfb9332a05))
* **store/sql:** add transaction retry on serialization failure and deadlock ([7e38258](https://github.com/tx0tx/retry/commit/7e382581873595216a3b7d8824cadf87ff0f4180))
* **transport/connect:** add a client interceptor with Retry-After and pushback classification ([c4837f1](https://github.com/tx0tx/retry/commit/c4837f1942caf761a995814bf468c3c6e8a1db71))
* **transport/grpc:** add client interceptors with status and pushback classification ([dfb5824](https://github.com/tx0tx/retry/commit/dfb58243ea60b05a113250f136fabdd2ba98abde))
* **transport/http:** add a retrying RoundTripper with Retry-After and idempotency rules ([f5b2298](https://github.com/tx0tx/retry/commit/f5b2298c0e2b396be290e5e2c60d3575adeb018a))


### Performance Improvements

* lock-free closed admission and open rejection, one clock read per call, no Exhausted for a rejected first attempt ([8e63ea7](https://github.com/tx0tx/retry/commit/8e63ea7fce2d94b17bcd2eef8ab143618f0d4e00))


### Documentation

* add license, notice and a quick-start README ([2d34d5d](https://github.com/tx0tx/retry/commit/2d34d5d2772e06be9418beeee7bdee8ea447003b))
* add the comparison results and a Compared with section ([c10757a](https://github.com/tx0tx/retry/commit/c10757a7413cf67bfc66c8d4cbbce2ee3984eca2))
* list the breaker, bulkhead and hedge stages in the README ([e555c9a](https://github.com/tx0tx/retry/commit/e555c9a1e53482da45142d3de5d4905fa0c91357))
* rewrite the README around the new API ([16b2e97](https://github.com/tx0tx/retry/commit/16b2e971b38c3a0cf6cbab64675fc797f38a64b8))
* update the comparison with the faster breaker and NoBackoff (median of 5) ([b069a73](https://github.com/tx0tx/retry/commit/b069a73a2ed8b18a02c738e0eddf5fefb409c687))

// Package retry calls an operation again when it fails, without making a struggling dependency worse.
//
// The zero-configuration form retries up to three times with exponential backoff and full jitter, under a
// retry budget of 10%, and retries every error except the ending of the caller's context and errors marked
// with Permanent:
//
//	v, err := retry.Do(ctx, func(ctx context.Context) (T, error) { ... })
//
// For anything that matters, build a Policy per dependency with New and keep it, because the budget and the
// circuit breaker live in it:
//
//	var api = retry.New(
//		retry.Attempts(5),
//		retry.Backoff(100*time.Millisecond, 5*time.Second),
//		retry.Timeout(2*time.Second), // per attempt
//		retry.Breaker(retry.FailureRate(0.5, 20)),
//		retry.Bulkhead(64),
//	)
//	v, err := retry.DoWith(ctx, api, fn)
//	err = api.Run(ctx, func(ctx context.Context) error { ... })
//
// # How it decides
//
// An attempt that fails is retried unless the error is marked Permanent, the caller's context has ended, the
// attempts are used up, the wait would pass the context's deadline, or the retry budget refuses (ErrBudget).
// The wait is the backoff, raised to the server's hint when the error carries one (After). An open breaker
// (ErrOpen) and a full bulkhead (ErrFull) reject a call at once and are not retried. When the retry stops,
// the error is an *Exhausted, which wraps the last error of the operation, so errors.Is and errors.As keep
// working on it.
//
// The stages of one policy do not multiply each other: New refuses a policy whose worst case is more than six
// attempts per call (see AllowStacking). Retrying at several layers of a program multiplies load all the
// same, so retry at one layer, and give a policy used inside an operation of another a single attempt with
// Attempts(1).
//
// The sub-packages retryhttp, retrygrpc, retryconnect, retrysql and retryotel connect a Policy to net/http,
// gRPC, Connect, database/sql and OpenTelemetry.
package retry

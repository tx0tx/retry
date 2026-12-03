// Package bench compares github.com/tx0tx/retry with cenkalti/backoff, failsafe-go and sony/gobreaker.
//
// It is a separate module so that the root module keeps zero requires. The benchmarks and the behaviour tests
// are in the _test files; the ergonomics*.go files hold the caller code that bench/README.md puts side by side,
// so that every snippet is compiled.
package bench

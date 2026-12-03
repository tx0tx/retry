package budget

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
)

func mustRatio(t *testing.T, ratio float64, burst int) Budget {
	t.Helper()
	b, err := Ratio(ratio, burst)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func drain(b Budget) int {
	n := 0
	for b.AllowRetry() {
		n++
		if n > 1_000_000 {
			break
		}
	}
	return n
}

func TestRatioStartsWithTheBurst(t *testing.T) {
	if got := drain(mustRatio(t, 0.1, 10)); got != 10 {
		t.Errorf("a fresh budget allowed %d retries, want the burst of 10", got)
	}
}

func TestRatioEarnsRetriesFromRequests(t *testing.T) {
	tests := []struct {
		name     string
		ratio    float64
		burst    int
		requests int
		want     int
	}{
		{"ten percent of a hundred requests", 0.1, 20, 100, 10},
		{"a few requests earn nothing", 0.1, 20, 5, 0},
		{"half", 0.5, 20, 20, 10},
		{"capped at the burst", 1, 3, 1000, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := mustRatio(t, tt.ratio, tt.burst)
			drain(b)
			for range tt.requests {
				b.Request()
			}
			if got := drain(b); got != tt.want {
				t.Errorf("allowed %d retries, want %d", got, tt.want)
			}
		})
	}
}

func TestRatioRefusesWhenEmpty(t *testing.T) {
	b := mustRatio(t, 0.1, 1)
	if !b.AllowRetry() || b.AllowRetry() {
		t.Error("a burst of 1 must allow exactly one retry")
	}
}

func TestRatioIgnoresResults(t *testing.T) {
	b := mustRatio(t, 0.1, 1)
	b.AllowRetry()
	b.Result(true)
	if b.AllowRetry() {
		t.Error("a success refilled a ratio budget")
	}
}

func TestInvalidConfiguration(t *testing.T) {
	tests := []struct {
		name string
		make func() (Budget, error)
	}{
		{"zero ratio", func() (Budget, error) { return Ratio(0, 10) }},
		{"ratio above one", func() (Budget, error) { return Ratio(1.5, 10) }},
		{"NaN ratio", func() (Budget, error) { return Ratio(math.NaN(), 10) }},
		{"ratio too small to deposit", func() (Budget, error) { return Ratio(1e-9, 10) }},
		{"zero burst", func() (Budget, error) { return Ratio(0.1, 0) }},
		{"huge burst", func() (Budget, error) { return Ratio(0.1, math.MaxInt32+1) }},
		{"grpc max tokens below one", func() (Budget, error) { return GRPCStyle(0.5, 0.1) }},
		{"grpc NaN max tokens", func() (Budget, error) { return GRPCStyle(math.NaN(), 0.1) }},
		{"grpc zero ratio", func() (Budget, error) { return GRPCStyle(10, 0) }},
		{"grpc ratio above max", func() (Budget, error) { return GRPCStyle(10, 11) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, err := tt.make()
			if err == nil || b != nil {
				t.Fatalf("got (%v, %v), want an error", b, err)
			}
			if !errors.Is(err, ErrInvalid) {
				t.Errorf("error %v does not wrap ErrInvalid", err)
			}
		})
	}
}

func TestMustPanicsOnError(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("Must(nil, err) did not panic")
		}
	}()
	Must(Ratio(0, 1))
}

func TestGRPCStyleThrottlesAtHalfFull(t *testing.T) {
	b, err := GRPCStyle(10, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !b.AllowRetry() {
		t.Fatal("a full bucket must allow retries")
	}
	for range 5 { // 10 -> 5, which is "at or below half": throttled
		b.Result(false)
	}
	if b.AllowRetry() {
		t.Error("a bucket at half must refuse retries")
	}
	b.Result(true) // 6 > 5
	if !b.AllowRetry() {
		t.Error("a success above half must allow retries again")
	}
}

func TestGRPCStyleBucketStaysInRange(t *testing.T) {
	b, err := GRPCStyle(4, 1)
	if err != nil {
		t.Fatal(err)
	}
	for range 100 {
		b.Result(false)
	}
	for range 3 {
		b.Result(true)
	}
	// Empty plus three successes is 3 tokens, above the half of 2.
	if !b.AllowRetry() {
		t.Error("three successes from empty should lift a max-4 bucket over half")
	}
}

func TestUnlimitedAlwaysAllows(t *testing.T) {
	b := Unlimited()
	b.Request()
	b.Result(false)
	for range 1000 {
		if !b.AllowRetry() {
			t.Fatal("Unlimited refused a retry")
		}
	}
}

func TestRatioStepsArePure(t *testing.T) {
	tests := []struct {
		name                       string
		tokens, amount, ceil, want int64
	}{
		{"deposit adds", 0, 100, 1000, 100},
		{"deposit caps", 950, 100, 1000, 1000},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := credit(tt.tokens, tt.amount, tt.ceil); got != tt.want {
				t.Errorf("credit = %d, want %d", got, tt.want)
			}
		})
	}
	if next, ok := debit(unit - 1); ok || next != unit-1 {
		t.Errorf("debit below one token = (%d, %v), want refusal and no change", next, ok)
	}
	if next, ok := debit(2 * unit); !ok || next != unit {
		t.Errorf("debit = (%d, %v), want (%d, true)", next, ok, unit)
	}
}

// The budget bound holds under contention: retries <= ratio*requests + burst.
func TestRatioBoundHoldsConcurrently(t *testing.T) {
	const (
		ratio    = 0.1
		burst    = 10
		workers  = 8
		requests = 5000
	)
	b := mustRatio(t, ratio, burst)
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range requests {
				b.Request()
				if b.AllowRetry() {
					allowed.Add(1)
				}
			}
		})
	}
	wg.Wait()
	if limit := ratio*workers*requests + burst; float64(allowed.Load()) > limit {
		t.Errorf("allowed %d retries, bound is %v", allowed.Load(), limit)
	}
}

// FuzzRatioNeverExceedsItsBound drives random request/retry sequences against the invariant
// retries <= ratio*requests + burst.
func FuzzRatioNeverExceedsItsBound(f *testing.F) {
	f.Add(0.1, 10, []byte{0, 1, 1, 0, 0, 0, 1})
	f.Add(1.0, 1, []byte{0, 1, 0, 1})
	f.Add(1e-6, 1, []byte{1, 1, 1, 1})
	f.Fuzz(func(t *testing.T, ratio float64, burst int, ops []byte) {
		b, err := Ratio(ratio, burst)
		if err != nil {
			t.Skip()
		}
		var requests, retries int
		for _, op := range ops {
			if op%2 == 0 {
				b.Request()
				requests++
			} else if b.AllowRetry() {
				retries++
			}
			if bound := ratio*float64(requests) + float64(burst); float64(retries) > bound+1e-9 {
				t.Fatalf("after %d requests and %d retries the bound %v is exceeded (ratio %v burst %d)",
					requests, retries, bound, ratio, burst)
			}
		}
	})
}

func FuzzGRPCStyleStaysInRange(f *testing.F) {
	f.Add(10.0, 0.5, []byte{0, 1, 1, 1, 0})
	f.Fuzz(func(t *testing.T, maxTokens, ratio float64, results []byte) {
		b, err := GRPCStyle(maxTokens, ratio)
		if err != nil {
			t.Skip()
		}
		g := b.(*grpcStyle) //nolint:forcetypeassert // the constructor returns this type
		for _, r := range results {
			b.Result(r%2 == 0)
			if tok := g.tokens.Load(); tok < 0 || tok > g.ceiling {
				t.Fatalf("tokens %d outside [0, %d]", tok, g.ceiling)
			}
		}
	})
}

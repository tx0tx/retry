package backoff

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/tx0tx/retry/internal/randx"
)

// withRand makes jitter reproducible for one test: rnd(n) = pick mod n.
func withRand(t *testing.T, pick int64) {
	t.Helper()
	old := randx.Int64N
	randx.Int64N = func(n int64) int64 { return pick % n }
	t.Cleanup(func() { randx.Int64N = old })
}

func TestDelay(t *testing.T) {
	tests := []struct {
		name  string
		b     Backoff
		retry int
		prev  time.Duration
		pick  int64
		want  time.Duration
	}{
		{"exponential doubles", Exponential(100*time.Millisecond, 2), 3, 0, 0, 800 * time.Millisecond},
		{"first retry waits the base", Exponential(100*time.Millisecond, 2), 0, 0, 0, 100 * time.Millisecond},
		{"cap limits growth", Exponential(100*time.Millisecond, 2).Cap(300 * time.Millisecond), 5, 0, 0, 300 * time.Millisecond},
		{"huge retry number saturates instead of overflowing", Exponential(time.Second, 10), 1000, 0, 0, math.MaxInt64},
		{"full jitter picks from zero to the ceiling", Exponential(time.Second, 2).FullJitter(), 1, 0, 250_000_000, 250 * time.Millisecond},
		{"equal jitter keeps half", Exponential(time.Second, 2).EqualJitter(), 1, 0, 0, time.Second},
		{"equal jitter adds the draw to the half", Exponential(time.Second, 2).EqualJitter(), 1, 0, 100_000_000, 1100 * time.Millisecond},
		{"floor raises a small jittered delay", Exponential(time.Second, 2).FullJitter().Floor(50 * time.Millisecond), 0, 0, 0, 50 * time.Millisecond},
		{"decorrelated starts at the base", Exponential(100*time.Millisecond, 2).Decorrelated(), 0, 0, 0, 100 * time.Millisecond},
		{"decorrelated spreads up to triple the previous delay", Exponential(100*time.Millisecond, 2).Decorrelated(), 3, time.Second, 500_000_000, 600 * time.Millisecond},
		{"decorrelated respects the cap", Exponential(100*time.Millisecond, 2).Cap(time.Second).Decorrelated(), 3, 10 * time.Second, 900_000_000, time.Second},
		{"constant", Constant(time.Second), 7, 0, 0, time.Second},
		{"constant never goes negative", Constant(-time.Second), 0, 0, 0, 0},
		{"linear grows by the step", Linear(time.Second), 2, 0, 0, 3 * time.Second},
		{"linear saturates", Linear(math.MaxInt64), 5, 0, 0, math.MaxInt64},
		{"schedule indexes by retry", Schedule(time.Second, 2*time.Second), 1, 0, 0, 2 * time.Second},
		{"schedule repeats its last entry", Schedule(time.Second, 2*time.Second), 9, 0, 0, 2 * time.Second},
		{"empty schedule waits nothing", Schedule(), 0, 0, 0, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			withRand(t, tt.pick)
			if got := tt.b.Delay(tt.retry, tt.prev); got != tt.want {
				t.Errorf("Delay(%d, %v) = %v, want %v", tt.retry, tt.prev, got, tt.want)
			}
		})
	}
}

func TestBoundsReportRangeOfDelay(t *testing.T) {
	tests := []struct {
		name       string
		b          Backoff
		retry      int
		wantLo, hi time.Duration
	}{
		{"no jitter is a point", Exponential(time.Second, 2), 2, 4 * time.Second, 4 * time.Second},
		{"full jitter spans zero to the ceiling", Exponential(time.Second, 2).Cap(3 * time.Second).FullJitter(), 4, 0, 3 * time.Second},
		{"equal jitter spans half to the ceiling", Exponential(time.Second, 2).EqualJitter(), 1, time.Second, 2 * time.Second},
		{"floor lifts the lower bound", Exponential(time.Second, 2).FullJitter().Floor(time.Millisecond), 1, time.Millisecond, 2 * time.Second},
		{"decorrelated spans base to cap", Exponential(time.Second, 2).Cap(9 * time.Second).Decorrelated(), 5, time.Second, 9 * time.Second},
		{"schedule is a point", Schedule(time.Second), 3, time.Second, time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lo, hi := Bounds(tt.b, tt.retry)
			if lo != tt.wantLo || hi != tt.hi {
				t.Errorf("Bounds = [%v, %v], want [%v, %v]", lo, hi, tt.wantLo, tt.hi)
			}
		})
	}
}

type opaque struct{}

func (opaque) Delay(int, time.Duration) time.Duration { return 0 }

func TestBoundsOfUnboundedStrategyIsEverything(t *testing.T) {
	lo, hi := Bounds(opaque{}, 0)
	if lo != 0 || hi != math.MaxInt64 {
		t.Errorf("Bounds = [%v, %v], want [0, MaxInt64]", lo, hi)
	}
}

func TestPlanListsWorstAndBestCases(t *testing.T) {
	b := Exponential(time.Second, 2).Cap(3 * time.Second).FullJitter()
	var got [][2]time.Duration
	for i, bounds := range Plan(b, 4) {
		if i != len(got) {
			t.Fatalf("retry index %d out of order", i)
		}
		got = append(got, bounds)
	}
	want := [][2]time.Duration{{0, time.Second}, {0, 2 * time.Second}, {0, 3 * time.Second}, {0, 3 * time.Second}}
	if len(got) != len(want) {
		t.Fatalf("Plan yielded %d entries, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("Plan[%d] = %v, want %v", i, got[i], want[i])
		}
	}
}

func TestPlanStopsWhenTheConsumerStops(t *testing.T) {
	n := 0
	for range Plan(Constant(time.Second), 10) {
		n++
		if n == 2 {
			break
		}
	}
	if n != 2 {
		t.Errorf("consumed %d entries, want 2", n)
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name string
		b    Validator
		ok   bool
	}{
		{"default builder", Exponential(time.Second, 2), true},
		{"zero builder", Builder{}, false},
		{"zero base", Exponential(0, 2), false},
		{"shrinking factor", Exponential(time.Second, 0.5), false},
		{"NaN factor", Exponential(time.Second, math.NaN()), false},
		{"infinite factor", Exponential(time.Second, math.Inf(1)), false},
		{"negative cap", Exponential(time.Second, 2).Cap(-1), false},
		{"floor above cap", Exponential(time.Second, 2).Cap(time.Second).Floor(2 * time.Second), false},
		{"negative constant", constant(-1), false},
		{"zero constant is fine", constant(0), true},
		{"zero linear step", linear(0), false},
		{"empty schedule", schedule(nil), false},
		{"negative schedule entry", schedule{time.Second, -1}, false},
		{"good schedule", schedule{time.Second}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.b.Validate()
			if (err == nil) != tt.ok {
				t.Fatalf("Validate() = %v, want ok=%v", err, tt.ok)
			}
			if err != nil && !errors.Is(err, ErrInvalid) {
				t.Errorf("error %v does not wrap ErrInvalid", err)
			}
		})
	}
}

func TestScheduleCopiesItsInput(t *testing.T) {
	in := []time.Duration{time.Second}
	s := Schedule(in...)
	in[0] = time.Hour
	if got := s.Delay(0, 0); got != time.Second {
		t.Errorf("Delay = %v, want the original 1s", got)
	}
}

func TestDefaultRandomSourceStaysInRange(t *testing.T) {
	b := Exponential(10*time.Millisecond, 2).Cap(time.Second).FullJitter()
	for retry := range 20 {
		lo, hi := Bounds(b, retry)
		for range 50 {
			if d := b.Delay(retry, 0); d < lo || d > hi {
				t.Fatalf("Delay(%d) = %v outside [%v, %v]", retry, d, lo, hi)
			}
		}
	}
}

// builderFrom turns fuzz input into a valid Builder, or reports that it cannot.
func builderFrom(base, limit, floor int64, factor float64, kind uint8) (Builder, bool) {
	b := Exponential(time.Duration(base), factor).Cap(time.Duration(limit)).Floor(time.Duration(floor))
	switch kind % 4 {
	case 1:
		b = b.FullJitter()
	case 2:
		b = b.EqualJitter()
	case 3:
		b = b.Decorrelated()
	}
	return b, b.Validate() == nil
}

func FuzzDelayStaysWithinBounds(f *testing.F) {
	f.Add(int64(time.Second), int64(time.Minute), int64(0), 2.0, uint8(1), 3, int64(time.Second), int64(12345))
	f.Add(int64(1), int64(0), int64(0), 1e300, uint8(3), 1<<30, int64(math.MaxInt64), int64(math.MaxInt64))
	f.Add(int64(math.MaxInt64), int64(0), int64(0), 2.0, uint8(2), 0, int64(0), int64(7))
	f.Fuzz(func(t *testing.T, base, limit, floor int64, factor float64, kind uint8, retry int, prev, pick int64) {
		b, ok := builderFrom(base, limit, floor, factor, kind)
		if !ok {
			t.Skip()
		}
		pick = max(pick, 0)
		old := randx.Int64N
		randx.Int64N = func(n int64) int64 { return pick % n }
		defer func() { randx.Int64N = old }()

		d := b.Delay(retry, time.Duration(max(prev, 0)))
		lo, hi := b.Bounds(retry)
		if d < 0 {
			t.Fatalf("negative delay %v", d)
		}
		if b.jitter != jitterDecorrelated && (d < lo || d > hi) {
			t.Fatalf("Delay(%d) = %v outside Bounds [%v, %v] for %+v", retry, d, lo, hi, b)
		}
		if b.jitter == jitterDecorrelated && b.limit > 0 && d > max(b.limit, b.floor) {
			t.Fatalf("decorrelated delay %v above cap %v", d, b.limit)
		}
	})
}

func FuzzJitteredStaysUnderCeiling(f *testing.F) {
	f.Add(uint8(1), int64(time.Second), int64(99))
	f.Add(uint8(2), int64(math.MaxInt64), int64(math.MaxInt64))
	f.Fuzz(func(t *testing.T, kind uint8, hi, pick int64) {
		hi, pick = max(hi, 0), max(pick, 0)
		got := jittered(jitterKind(kind%3), time.Duration(hi), func(n int64) int64 { return pick % n })
		if got < 0 || got > time.Duration(hi) {
			t.Fatalf("jittered(%d, %d) = %v, outside [0, hi]", kind%3, hi, got)
		}
		if jitterKind(kind%3) == jitterEqual && got < time.Duration(hi)/2 {
			t.Fatalf("equal jitter %v below half of %v", got, time.Duration(hi))
		}
	})
}

func FuzzExponentialIsMonotonicAndSafe(f *testing.F) {
	f.Add(int64(time.Millisecond), 2.0, 5)
	f.Add(int64(math.MaxInt64), 1e308, 1<<20)
	f.Fuzz(func(t *testing.T, base int64, factor float64, retry int) {
		if factor < 1 || math.IsNaN(factor) || math.IsInf(factor, 0) {
			t.Skip()
		}
		d := exponential(time.Duration(base), factor, retry)
		if d < 0 {
			t.Fatalf("negative result %v", d)
		}
		if retry >= 0 && retry < math.MaxInt32 && exponential(time.Duration(base), factor, retry+1) < d {
			t.Fatalf("not monotonic at retry %d", retry)
		}
	})
}

package retry

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/failure"
)

// FuzzDelayCombinesBackoffAndAdvice checks the pure delay step: never negative; at least the hint unless the
// hint is exact; exactly the hint when it is; a hint over the limit stops the retry.
func FuzzDelayCombinesBackoffAndAdvice(f *testing.F) {
	f.Add(int64(time.Second), int64(2*time.Second), false, int64(time.Minute))
	f.Add(int64(0), int64(math.MaxInt64), true, int64(math.MaxInt64))
	f.Add(int64(-5), int64(-5), false, int64(1))
	f.Fuzz(func(t *testing.T, base, after int64, exact bool, maxHinted int64) {
		if maxHinted <= 0 {
			t.Skip()
		}
		s := &stage{backoff: backoff.Constant(time.Duration(base)), maxHinted: time.Duration(maxHinted)}
		adv := failure.Advice{Class: failure.ClassThrottled, After: time.Duration(after), Exact: exact}
		d, err := s.delay(adv, 0, 0)
		switch {
		case after > maxHinted:
			if !errors.Is(err, errHintTooLong) {
				t.Fatalf("hint %d over limit %d: err = %v, want errHintTooLong", after, maxHinted, err)
			}
		case err != nil:
			t.Fatalf("unexpected error %v", err)
		case d < 0:
			t.Fatalf("negative delay %v", d)
		case after > 0 && exact && d != time.Duration(after):
			t.Fatalf("exact hint %d produced %v", after, d)
		case after > 0 && !exact && d < time.Duration(after):
			t.Fatalf("at-least hint %d produced %v", after, d)
		}
	})
}

func FuzzExhaustedHistoryIsBounded(f *testing.F) {
	f.Add(uint8(0))
	f.Add(uint8(7))
	f.Fuzz(func(t *testing.T, n uint8) {
		var e Exhausted
		for i := range n {
			e.record(errors.New(string(rune('a' + i%26))))
		}
		e.attempts = int(n)
		count, prev := 0, 0
		for attempt := range e.History() {
			count++
			if attempt <= prev || attempt > int(n) {
				t.Fatalf("attempt number %d out of order or range (n=%d)", attempt, n)
			}
			prev = attempt
		}
		if want := min(int(n), historySize); count != want {
			t.Fatalf("history has %d entries, want %d", count, want)
		}
	})
}

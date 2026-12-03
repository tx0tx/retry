package hedge

import (
	"slices"
	"testing"
	"time"
)

func TestSchedDecisions(t *testing.T) {
	tests := []struct {
		name   string
		max    int
		events []schedEvent
		want   []schedAction
	}{
		{
			name:   "the timer launches a hedge only while attempts remain",
			max:    2,
			events: []schedEvent{evTimer, evTimer},
			want:   []schedAction{actLaunch, actNone}, // the stage calls launch after the first
		},
		{
			name:   "a transient failure launches the next attempt at once",
			max:    2,
			events: []schedEvent{evTransient},
			want:   []schedAction{actLaunch},
		},
		{
			name:   "a success decides the call and cancels the rest",
			max:    2,
			events: []schedEvent{evSuccess, evLoser},
			want:   []schedAction{actCancelOthers, actNone},
		},
		{
			name:   "a fatal failure decides the call and cancels the rest",
			max:    2,
			events: []schedEvent{evFatal},
			want:   []schedAction{actCancelOthers},
		},
		{
			name:   "a denied launch stops further launches but not the running attempt",
			max:    3,
			events: []schedEvent{evDenied, evTimer, evSuccess},
			want:   []schedAction{actNone, actNone, actCancelOthers},
		},
		{
			name:   "the caller's context ending stops launches",
			max:    3,
			events: []schedEvent{evStop, evTimer, evTransient},
			want:   []schedAction{actNone, actNone, actNone},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := sched{max: tt.max}
			s.launch() // the first attempt
			for i, ev := range tt.events {
				got := s.step(ev)
				if got != tt.want[i] {
					t.Fatalf("event %d: action %d, want %d", i, got, tt.want[i])
				}
				if got == actLaunch && ev == evTimer {
					s.launch()
				}
				if got == actLaunch && ev == evTransient {
					s.launch()
				}
			}
		})
	}
}

func TestSchedNeverExceedsTheCap(t *testing.T) {
	s := sched{max: 3}
	s.launch()
	for range 10 {
		if s.step(evTimer) == actLaunch {
			s.launch()
		}
	}
	if s.launched != 3 {
		t.Errorf("launched %d attempts, cap is 3", s.launched)
	}
}

// FuzzSchedKeepsItsInvariants drives the scheduler with random legal event sequences.
func FuzzSchedKeepsItsInvariants(f *testing.F) {
	f.Add(uint8(3), []byte{0, 0, 1, 2, 4, 3, 3})
	f.Add(uint8(2), []byte{5, 0, 1, 1, 6})
	f.Fuzz(func(t *testing.T, capacity uint8, script []byte) {
		s := sched{max: int(capacity%2) + 2}
		s.launch()
		cancels, decidedAt := 0, -1
		for i, b := range script {
			ev := schedEvent(b % 7)
			finishes := ev == evTransient || ev == evFatal || ev == evSuccess || ev == evLoser
			if finishes && s.inflight == 0 {
				continue // an attempt can only finish if one is running
			}
			if ev == evLoser && !s.decided {
				continue // a loser only exists after the call is decided
			}
			wasDecided := s.decided
			act := s.step(ev)
			switch act {
			case actLaunch:
				if wasDecided || s.noMore || s.launched >= s.max {
					t.Fatalf("step %d: asked to launch when it must not (%+v)", i, s)
				}
				s.launch()
			case actCancelOthers:
				cancels++
				if decidedAt < 0 {
					decidedAt = i
				}
			case actNone:
			}
			if s.inflight < 0 || s.inflight > s.launched || s.launched > s.max {
				t.Fatalf("step %d: counts out of range: %+v", i, s)
			}
			if cancels > 1 {
				t.Fatalf("step %d: cancel-others asked twice", i)
			}
		}
	})
}

func TestQuantileOfIsTheNearestRank(t *testing.T) {
	ms := func(n ...int) []time.Duration {
		out := make([]time.Duration, len(n))
		for i, v := range n {
			out[i] = time.Duration(v) * time.Millisecond
		}
		return out
	}
	tests := []struct {
		name   string
		sorted []time.Duration
		q      float64
		want   time.Duration
	}{
		{"no samples", nil, 0.95, 0},
		{"one sample", ms(7), 0.5, 7 * time.Millisecond},
		{"p50 of ten is the fifth", ms(1, 2, 3, 4, 5, 6, 7, 8, 9, 10), 0.5, 5 * time.Millisecond},
		{"p95 of twenty is the nineteenth", ms(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20), 0.95, 19 * time.Millisecond},
		{"a tiny quantile is the minimum", ms(3, 4, 5), 0.0001, 3 * time.Millisecond},
		{"a quantile near one is the maximum", ms(3, 4, 5), 0.9999, 5 * time.Millisecond},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := quantileOf(tt.sorted, tt.q); got != tt.want {
				t.Errorf("quantileOf = %v, want %v", got, tt.want)
			}
		})
	}
}

// FuzzQuantileOf checks that the result is a sample, covers at least a q share of them, and grows with q.
func FuzzQuantileOf(f *testing.F) {
	f.Add([]byte{1, 5, 9, 200}, uint16(500), uint16(950))
	f.Add([]byte{}, uint16(1), uint16(999))
	f.Fuzz(func(t *testing.T, raw []byte, qa, qb uint16) {
		sorted := make([]time.Duration, len(raw))
		for i, b := range raw {
			sorted[i] = time.Duration(b)
		}
		slices.Sort(sorted)
		lo, hi := float64(qa%999+1)/1000, float64(qb%999+1)/1000
		if lo > hi {
			lo, hi = hi, lo
		}
		a, b := quantileOf(sorted, lo), quantileOf(sorted, hi)
		if len(sorted) == 0 {
			if a != 0 || b != 0 {
				t.Fatalf("no samples gave %v and %v", a, b)
			}
			return
		}
		if a > b {
			t.Fatalf("quantile fell from %v at q=%v to %v at q=%v", a, lo, b, hi)
		}
		if !slices.Contains(sorted, b) {
			t.Fatalf("result %v is not a sample", b)
		}
		below := 0
		for _, v := range sorted {
			if v <= b {
				below++
			}
		}
		if float64(below) < hi*float64(len(sorted))-1e-9 {
			t.Fatalf("only %d of %d samples are at or below the q=%v quantile %v", below, len(sorted), hi, b)
		}
	})
}

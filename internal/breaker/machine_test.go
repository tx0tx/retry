package breaker

import (
	"testing"
	"time"

	"github.com/tx0tx/retry/internal/backoff"
)

var t0 = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

func testConfig(mod func(*config)) *config {
	c := &config{
		rate: 0.5, rateOn: true, minCalls: 4, window: 10 * time.Second,
		openBase: 5 * time.Second, probes: 2,
	}
	if mod != nil {
		mod(c)
	}
	c.openBackoff = backoff.Exponential(c.openBase, 2).Cap(maxOpenFactor * c.openBase)
	return c
}

func zeroRnd(int64) int64 { return 0 }

// run is a scripted client of a machine.
type run struct {
	t   *testing.T
	m   *machine
	now time.Time
}

func newRun(t *testing.T, mod func(*config)) *run {
	t.Helper()
	return &run{t: t, m: newMachine(testConfig(mod), zeroRnd), now: t0}
}

func (r *run) advance(d time.Duration) { r.now = r.now.Add(d) }

// call admits a call and, if admitted, finishes it with o.
func (r *run) call(o outcome) action {
	r.t.Helper()
	act := r.m.step(r.now, event{kind: evAdmit})
	if act.admit {
		r.m.step(r.now, event{kind: evDone, gen: act.gen, outcome: o})
	}
	return act
}

func (r *run) want(s State) {
	r.t.Helper()
	if r.m.state != s {
		r.t.Fatalf("state = %v, want %v", r.m.state, s)
	}
}

func TestMachineTripsAndRecovers(t *testing.T) {
	tests := []struct {
		name string
		mod  func(*config)
		run  func(r *run)
	}{
		{
			name: "consecutive failures trip at exactly the configured count",
			mod:  func(c *config) { c.rateOn, c.consecutive = false, 3 },
			run: func(r *run) {
				r.call(failed)
				r.call(failed)
				r.want(Closed)
				r.call(failed)
				r.want(Open)
			},
		},
		{
			name: "a success resets the run of consecutive failures",
			mod:  func(c *config) { c.rateOn, c.consecutive = false, 3 },
			run: func(r *run) {
				r.call(failed)
				r.call(failed)
				r.call(success)
				r.call(failed)
				r.call(failed)
				r.want(Closed)
			},
		},
		{
			name: "the failure rate needs min calls before it can trip",
			run: func(r *run) {
				r.call(failed)
				r.call(failed)
				r.call(failed)
				r.want(Closed) // 100% failures but only 3 of 4 calls
				r.call(failed)
				r.want(Open)
			},
		},
		{
			name: "a rate below the threshold stays closed",
			run: func(r *run) {
				for range 3 {
					r.call(success)
				}
				r.call(failed) // 25%
				r.want(Closed)
			},
		},
		{
			name: "failures older than the window no longer count",
			run: func(r *run) {
				for range 3 {
					r.call(failed)
				}
				r.advance(11 * time.Second)
				r.call(failed) // the window holds one call
				r.want(Closed)
			},
		},
		{
			name: "failures in the same window across buckets still count",
			run: func(r *run) {
				for range 3 {
					r.call(failed)
					r.advance(time.Second)
				}
				r.call(failed)
				r.want(Open)
			},
		},
		{
			name: "slow calls trip when their share reaches the rate",
			mod:  func(c *config) { c.rateOn, c.slowAfter, c.slowRate = false, time.Second, 0.5 },
			run: func(r *run) {
				slow := func() {
					act := r.m.step(r.now, event{kind: evAdmit})
					r.m.step(r.now, event{kind: evDone, gen: act.gen, outcome: success, slow: true})
				}
				slow()
				r.call(success)
				r.call(success)
				r.want(Closed)
				slow()
				slow() // 3 slow of 5
				r.want(Open)
			},
		},
		{
			name: "ignored outcomes count for nothing",
			mod:  func(c *config) { c.rateOn, c.consecutive = false, 2 },
			run: func(r *run) {
				r.call(failed)
				for range 10 {
					r.call(ignored)
				}
				r.want(Closed)
				r.call(failed)
				r.want(Open)
			},
		},
		{
			name: "an open breaker rejects until the period ends, then admits the probes",
			run: func(r *run) {
				for range 4 {
					r.call(failed)
				}
				r.want(Open)
				r.advance(5*time.Second - 1)
				if r.call(success).admit {
					t.Error("admitted before the open period ended")
				}
				r.advance(1)
				act := r.m.step(r.now, event{kind: evAdmit})
				if !act.admit || !act.probe || act.to != HalfOpen {
					t.Errorf("first call after the period = %+v, want an admitted probe moving to half-open", act)
				}
			},
		},
		{
			name: "half-open admits exactly the configured probes and rejects the rest",
			run: func(r *run) {
				for range 4 {
					r.call(failed)
				}
				r.advance(5 * time.Second)
				admitted := 0
				for range 10 {
					if r.m.step(r.now, event{kind: evAdmit}).admit {
						admitted++
					}
				}
				if admitted != 2 {
					t.Errorf("admitted %d probes, want 2", admitted)
				}
			},
		},
		{
			name: "all probes succeeding closes the breaker with a fresh window",
			run: func(r *run) {
				for range 4 {
					r.call(failed)
				}
				r.advance(5 * time.Second)
				r.call(success)
				r.want(HalfOpen)
				r.call(success)
				r.want(Closed)
				r.call(failed)
				r.want(Closed) // the old failures are gone
			},
		},
		{
			name: "one failed probe reopens the breaker",
			run: func(r *run) {
				for range 4 {
					r.call(failed)
				}
				r.advance(5 * time.Second)
				r.call(failed)
				r.want(Open)
			},
		},
		{
			name: "an ignored probe releases its slot without counting",
			run: func(r *run) {
				for range 4 {
					r.call(failed)
				}
				r.advance(5 * time.Second)
				r.call(ignored)
				r.call(ignored)
				r.call(ignored)
				r.want(HalfOpen)
				r.call(success)
				r.call(success)
				r.want(Closed)
			},
		},
		{
			name: "an outcome from before a state change is dropped",
			run: func(r *run) {
				old := r.m.step(r.now, event{kind: evAdmit})
				for range 4 {
					r.call(failed)
				}
				r.advance(5 * time.Second)
				r.call(success) // probe 1 of 2
				r.m.step(r.now, event{kind: evDone, gen: old.gen, outcome: failed})
				r.want(HalfOpen)
				r.call(success)
				r.want(Closed)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { tt.run(newRun(t, tt.mod)) })
	}
}

func TestMachineReopenDoublesThePeriodUpToTheCap(t *testing.T) {
	r := newRun(t, func(c *config) { c.rateOn, c.consecutive, c.probes = false, 1, 1 })
	r.call(failed)
	want := []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, 40 * time.Second, 40 * time.Second}
	for i, w := range want {
		period := w
		if got := r.m.openUntil.Sub(r.now); got != period {
			t.Fatalf("open period %d = %v, want %v", i, got, period)
		}
		r.advance(period)
		r.call(failed) // the probe fails
	}
	r.advance(r.m.openUntil.Sub(r.now))
	r.call(success)
	r.want(Closed)
	r.call(failed)
	if got := r.m.openUntil.Sub(r.now); got != 5*time.Second {
		t.Errorf("period after closing = %v, want the base again", got)
	}
}

func TestMachineRampAdmitsARisingShare(t *testing.T) {
	cfg := testConfig(func(c *config) { c.rateOn, c.consecutive, c.probes, c.ramp = false, 1, 1, 10*time.Second })
	admits := func(roll int64, at time.Duration) bool {
		m := newMachine(cfg, func(int64) int64 { return roll })
		m.rampFrom, m.rampTo = t0, t0.Add(cfg.ramp)
		return m.step(t0.Add(at), event{kind: evAdmit}).admit
	}
	tests := []struct {
		name string
		roll int64
		at   time.Duration
		want bool
	}{
		{"the first instant admits the floor share", rampFloor - 1, 0, true},
		{"the first instant rejects above the floor", rampFloor, 0, false},
		{"halfway admits about half", 549, 5 * time.Second, true},
		{"halfway rejects above half", 550, 5 * time.Second, false},
		{"after the ramp everything is admitted", rampScale - 1, 10 * time.Second, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := admits(tt.roll, tt.at); got != tt.want {
				t.Errorf("admitted = %v, want %v", got, tt.want)
			}
		})
	}
}

// model is a deliberately naive reference of the machine, written from the documented behavior: it keeps
// every record and recounts the window from scratch.
type model struct {
	cfg       *config
	state     State
	gen       uint64
	origin    time.Time
	hasOrigin bool
	recs      []mrec
	consec    int
	openUntil time.Time
	reopens   int
	admitted  int
	succeeded int
}

type mrec struct {
	idx        int64
	fail, slow bool
}

func (o *model) admit(now time.Time) bool {
	switch o.state {
	case Closed:
		return true
	case Open:
		if now.Before(o.openUntil) {
			return false
		}
		o.state, o.gen, o.admitted, o.succeeded = HalfOpen, o.gen+1, 1, 0
		return true
	case HalfOpen:
		if o.admitted < o.cfg.probes {
			o.admitted++
			return true
		}
	}
	return false
}

func (o *model) done(now time.Time, gen uint64, out outcome, slow bool) {
	if gen != o.gen {
		return
	}
	switch o.state {
	case Closed:
		o.closedDone(now, out, slow)
	case HalfOpen:
		switch out {
		case ignored:
			o.admitted--
		case failed:
			o.reopens++
			o.trip(now)
		case success:
			o.succeeded++
			if o.succeeded >= o.cfg.probes {
				o.state, o.gen, o.reopens = Closed, o.gen+1, 0
				o.recs, o.hasOrigin, o.consec = nil, false, 0
			}
		}
	case Open:
	}
}

func (o *model) closedDone(now time.Time, out outcome, slow bool) {
	if out == ignored {
		return
	}
	if !o.hasOrigin {
		o.origin, o.hasOrigin = now, true
	}
	width := o.cfg.window / buckets
	cur := int64(now.Sub(o.origin) / width)
	o.recs = append(o.recs, mrec{idx: cur, fail: out == failed, slow: slow})
	if out == failed {
		o.consec++
	} else {
		o.consec = 0
	}
	var calls, fails, slows int
	for _, r := range o.recs {
		if r.idx > cur-buckets {
			calls++
			if r.fail {
				fails++
			}
			if r.slow {
				slows++
			}
		}
	}
	c := o.cfg
	trip := c.consecutive > 0 && o.consec >= c.consecutive
	if calls >= c.minCalls {
		trip = trip || (c.rateOn && float64(fails) >= c.rate*float64(calls)) ||
			(c.slowAfter > 0 && float64(slows) >= c.slowRate*float64(calls))
	}
	if trip {
		o.trip(now)
	}
}

func (o *model) trip(now time.Time) {
	period := min(o.cfg.openBase<<o.reopens, maxOpenFactor*o.cfg.openBase)
	o.state, o.gen = Open, o.gen+1
	o.recs, o.hasOrigin, o.consec = nil, false, 0
	o.openUntil = now.Add(period)
}

// FuzzMachineAgainstReferenceModel drives the machine and a naive model with the same random sequence of
// admissions, completions and time jumps and requires identical decisions and states.
func FuzzMachineAgainstReferenceModel(f *testing.F) {
	f.Add(uint8(3), uint8(2), uint8(1), uint8(1), []byte{0, 1, 1, 0, 1, 5, 0, 0, 3, 40, 0, 1, 2, 0, 1})
	f.Add(uint8(0), uint8(1), uint8(2), uint8(0), []byte{0, 0, 0, 0, 5, 5, 9, 1, 1, 1, 1, 1})
	f.Fuzz(func(t *testing.T, consec, minCalls, probes, flags uint8, script []byte) {
		cfg := testConfig(func(c *config) {
			c.consecutive = int(consec % 5)
			c.minCalls = int(minCalls%5) + 1
			c.probes = int(probes%3) + 1
			c.rateOn = flags&1 == 0 || c.consecutive == 0 && flags&2 == 0
			c.rate = []float64{0.25, 0.5, 1}[(flags>>2)%3]
			if flags&16 != 0 {
				c.slowAfter, c.slowRate = time.Second, 0.5
			}
		})
		m, ref := newMachine(cfg, zeroRnd), &model{cfg: cfg}
		var open []uint64 // generations of admitted, unfinished calls
		now := t0
		for _, b := range script {
			switch b % 4 {
			case 0:
				act := m.step(now, event{kind: evAdmit})
				if want := ref.admit(now); act.admit != want {
					t.Fatalf("admit at %v: machine %v, model %v", now.Sub(t0), act.admit, want)
				}
				if act.admit {
					open = append(open, act.gen)
				}
			case 1, 2:
				if len(open) == 0 {
					continue
				}
				i := int(b>>2) % len(open)
				gen := open[i]
				open = append(open[:i], open[i+1:]...)
				out, slow := outcome((b>>5)%3), b&0x80 != 0
				m.step(now, event{kind: evDone, gen: gen, outcome: out, slow: slow})
				ref.done(now, gen, out, slow)
			case 3:
				now = now.Add(time.Duration(b>>2) * 100 * time.Millisecond)
			}
			if m.state != ref.state || m.gen != ref.gen {
				t.Fatalf("at %v: machine (%v, gen %d), model (%v, gen %d)", now.Sub(t0), m.state, m.gen, ref.state, ref.gen)
			}
			if m.state == HalfOpen && m.admitted > cfg.probes {
				t.Fatalf("half-open holds %d probes, limit %d", m.admitted, cfg.probes)
			}
		}
	})
}

// FuzzMachineOpenPeriodStaysWithinJitterBounds checks the jittered open period for any random draw.
func FuzzMachineOpenPeriodStaysWithinJitterBounds(f *testing.F) {
	f.Add(int64(5e9), uint8(20), uint8(0), int64(0))
	f.Add(int64(1), uint8(99), uint8(7), int64(1<<62))
	f.Fuzz(func(t *testing.T, base int64, jitterPct, reopens uint8, draw int64) {
		if base <= 0 || base > int64(maxDuration) || draw < 0 {
			t.Skip()
		}
		cfg := testConfig(func(c *config) { c.openBase, c.jitter = time.Duration(base), float64(jitterPct%100)/100 })
		m := newMachine(cfg, func(n int64) int64 { return draw % n })
		m.reopens = int(reopens)
		d := m.openFor()
		nominal := cfg.openBackoff.Delay(int(reopens), 0)
		lo := nominal - time.Duration(float64(nominal)*cfg.jitter)
		hi := nominal + time.Duration(float64(nominal)*cfg.jitter)
		if d < lo || d > hi || d <= 0 {
			t.Fatalf("open period %v outside [%v, %v] (nominal %v)", d, lo, hi, nominal)
		}
		if nominal > maxOpenFactor*cfg.openBase {
			t.Fatalf("nominal %v above the cap %v", nominal, maxOpenFactor*cfg.openBase)
		}
	})
}

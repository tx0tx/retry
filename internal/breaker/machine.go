package breaker

import (
	"time"

	"github.com/tx0tx/retry/internal/backoff"
)

// State is the position of the breaker. The values are what resilience.Event.From and To carry.
type State uint8

// Breaker states.
const (
	Closed   State = iota // calls pass; outcomes are counted
	Open                  // calls are rejected until the open period ends
	HalfOpen              // a fixed number of probe calls pass; the rest are rejected
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	}
	return "invalid"
}

// buckets is the number of slots the sliding window is divided into.
const buckets = 10

// rampScale is the resolution of the ramp's admit fraction.
const rampScale = 1000

// rampFloor is the fraction of calls admitted at the start of a ramp, in units of rampScale.
const rampFloor = 100

// maxOpenFactor caps how far repeated reopening multiplies the open period.
const maxOpenFactor = 8

// config is the immutable tuning of a machine.
type config struct {
	rate        float64       // trip when failures/calls reaches this over the window; used when rateOn
	rateOn      bool          // the failure-rate condition is enabled
	minCalls    int           // calls in the window before a rate condition may trip
	window      time.Duration // sliding window, divided into buckets
	consecutive int           // trip after this many failures in a row; 0 disables
	slowAfter   time.Duration // a call at least this long is slow; 0 disables the slow-call condition
	slowRate    float64       // trip when slow/calls reaches this over the window
	openBase    time.Duration // base open period
	jitter      float64       // the open period is drawn from [d*(1-jitter), d*(1+jitter)]
	probes      int           // calls admitted in half-open
	ramp        time.Duration // length of the gradual re-admission after closing; 0 disables
	openBackoff backoff.Backoff
}

// outcome is what a finished call says about the backend.
type outcome uint8

const (
	success outcome = iota
	failed
	ignored // says nothing about the backend: caller cancellation, a benign error
)

type eventKind uint8

const (
	evAdmit eventKind = iota // a call wants to start
	evDone                   // a call finished
)

// event is the input of step.
type event struct {
	kind    eventKind
	gen     uint64  // evDone: the generation the call was admitted in
	outcome outcome // evDone
	slow    bool    // evDone: the call took at least config.slowAfter
}

// action is the output of step.
type action struct {
	admit bool   // evAdmit: the call may run
	probe bool   // evAdmit: it runs as a half-open probe
	gen   uint64 // evAdmit: pass back in the call's evDone
	moved bool   // the state changed during this step
	from  State
	to    State
}

type bucket struct{ calls, failures, slow uint32 }

// machine is the breaker's pure core: all of its behavior is the step function of (state, now, event). It does
// no I/O, reads no clock and holds no goroutines. The only outside input is rnd, for jitter and the ramp, which
// tests replace. It is not safe for concurrent use; the stage serializes access.
type machine struct {
	cfg *config
	rnd func(n int64) int64 // uniform in [0, n), n > 0

	state State
	gen   uint64 // incremented on every state change; stale outcomes are ignored

	// closed: the sliding window
	ring     [buckets]bucket
	head     int
	start    time.Time // start of the head bucket
	tot      bucket    // sum over ring
	consec   int
	rampFrom time.Time
	rampTo   time.Time

	// open
	openUntil time.Time
	reopens   int

	// half-open
	admitted  int // probes admitted and not released
	succeeded int
}

func newMachine(cfg *config, rnd func(int64) int64) *machine {
	return &machine{cfg: cfg, rnd: rnd}
}

// step applies ev at now and reports what to do.
func (m *machine) step(now time.Time, ev event) action {
	before := m.state
	var act action
	switch ev.kind {
	case evAdmit:
		act = m.admit(now)
	case evDone:
		m.done(now, ev)
	}
	act.gen = m.gen
	if m.state != before {
		act.moved, act.from, act.to = true, before, m.state
	}
	return act
}

func (m *machine) admit(now time.Time) action {
	switch m.state {
	case Closed:
		return action{admit: m.rampAdmits(now)}
	case Open:
		if now.Before(m.openUntil) {
			return action{}
		}
		m.move(HalfOpen)
		m.admitted, m.succeeded = 1, 0
		return action{admit: true, probe: true}
	case HalfOpen:
		if m.admitted >= m.cfg.probes {
			return action{}
		}
		m.admitted++
		return action{admit: true, probe: true}
	}
	return action{}
}

func (m *machine) done(now time.Time, ev event) {
	if ev.gen != m.gen {
		return // admitted in an earlier state: says nothing about this one
	}
	switch m.state {
	case Closed:
		m.record(now, ev)
	case HalfOpen:
		m.probeDone(now, ev)
	case Open:
	}
}

// record counts a finished call in the window and trips the breaker if a condition is met.
func (m *machine) record(now time.Time, ev event) {
	if ev.outcome == ignored {
		return
	}
	m.rotate(now)
	b := &m.ring[m.head]
	b.calls++
	m.tot.calls++
	if ev.slow {
		b.slow++
		m.tot.slow++
	}
	if ev.outcome == failed {
		b.failures++
		m.tot.failures++
		m.consec++
	} else {
		m.consec = 0
	}
	if m.shouldTrip() {
		m.trip(now)
	}
}

func (m *machine) shouldTrip() bool {
	c := m.cfg
	if c.consecutive > 0 && m.consec >= c.consecutive {
		return true
	}
	if int(m.tot.calls) < c.minCalls {
		return false
	}
	calls := float64(m.tot.calls)
	if c.rateOn && float64(m.tot.failures) >= c.rate*calls {
		return true
	}
	return c.slowAfter > 0 && float64(m.tot.slow) >= c.slowRate*calls
}

// rotate advances the window to now, dropping buckets that have aged out. Bucket boundaries stay aligned to the
// time the window started, so the result depends only on the timestamps, not on when rotate happened to run.
func (m *machine) rotate(now time.Time) {
	width := m.cfg.window / buckets
	if m.start.IsZero() {
		m.start = now
		return
	}
	n := int64(now.Sub(m.start) / width)
	if n <= 0 {
		return
	}
	if n >= buckets {
		m.ring, m.tot, m.head = [buckets]bucket{}, bucket{}, 0
	} else {
		for range n {
			m.head = (m.head + 1) % buckets
			old := m.ring[m.head]
			m.tot.calls -= old.calls
			m.tot.failures -= old.failures
			m.tot.slow -= old.slow
			m.ring[m.head] = bucket{}
		}
	}
	m.start = m.start.Add(time.Duration(n) * width)
}

func (m *machine) probeDone(now time.Time, ev event) {
	switch ev.outcome {
	case ignored:
		m.admitted-- // the slot is released, not counted
	case failed:
		m.reopens++
		m.trip(now)
	case success:
		m.succeeded++
		if m.succeeded >= m.cfg.probes {
			m.close(now)
		}
	}
}

// trip opens the breaker for the current open period.
func (m *machine) trip(now time.Time) {
	m.move(Open)
	m.openUntil = now.Add(m.openFor())
}

func (m *machine) close(now time.Time) {
	m.move(Closed)
	m.reopens = 0
	m.resetWindow()
	if m.cfg.ramp > 0 {
		m.rampFrom, m.rampTo = now, now.Add(m.cfg.ramp)
	}
}

func (m *machine) resetWindow() {
	m.ring, m.tot, m.head, m.consec, m.start = [buckets]bucket{}, bucket{}, 0, 0, time.Time{}
}

func (m *machine) move(to State) {
	m.state = to
	m.gen++
	if to == Open {
		m.resetWindow()
	}
}

// openFor is the open period after reopens consecutive failed probes: the base, doubled per reopen up to
// maxOpenFactor times, then jittered.
func (m *machine) openFor() time.Duration {
	d := m.cfg.openBackoff.Delay(m.reopens, 0)
	span := int64(float64(d) * m.cfg.jitter)
	if span <= 0 {
		return d
	}
	return d - time.Duration(span) + time.Duration(m.rnd(2*span+1))
}

// rampAdmits reports whether a call arriving while closed is let through. After a close with a ramp, the
// admitted fraction rises linearly from rampFloor/rampScale to one over the ramp.
func (m *machine) rampAdmits(now time.Time) bool {
	if m.rampTo.IsZero() || !now.Before(m.rampTo) {
		return true
	}
	if !now.After(m.rampFrom) {
		return m.rnd(rampScale) < rampFloor
	}
	frac := int64(now.Sub(m.rampFrom)) * (rampScale - rampFloor) / int64(m.cfg.ramp)
	return m.rnd(rampScale) < rampFloor+frac
}

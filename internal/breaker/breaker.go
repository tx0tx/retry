// Package breaker is the circuit breaker stage. It stops calling a dependency that keeps failing, so the
// dependency can recover and callers fail fast instead of piling up.
//
// The breaker is Closed while the dependency looks healthy and counts outcomes in a sliding window (ten
// buckets). It trips to Open when the failure rate over the window, a run of consecutive failures, or the
// share of slow calls crosses its threshold. Open lasts a jittered period, so a fleet of clients does not
// probe in lockstep, and the period grows when a probe fails. After it the breaker is HalfOpen and admits
// exactly the configured number of probe calls; every other call is rejected at once with ErrOpen, so
// recovery is not a thundering herd. If all probes succeed the breaker closes, optionally ramping traffic
// back up (WithRamp); if one fails it opens again.
//
// Only outcomes that say something about the dependency are counted. A call that ends because its context
// was canceled (the caller gave up, an outer stage or a hedge canceled a loser) is ignored, as is an error
// the classifier marks Benign, and so is an error classified Permanent (a bad request, or a local rejection from
// an inner stage, is not evidence of an unhealthy dependency). A deadline that expired while the call's own
// context was still alive counts as a failure: the dependency was too slow. Everything else counts. Pass
// WithClassifier to change the classification.
//
// ErrOpen advises failure.ClassPermanent, so a retry stage that sits outside the breaker does not retry
// into it. Prefer placing the breaker inside the retry stage: each attempt is then judged on its own.
package breaker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tx0tx/retry/internal/backoff"
	"github.com/tx0tx/retry/internal/failure"
	"github.com/tx0tx/retry/internal/randx"
	"github.com/tx0tx/retry/internal/resilience"
)

const (
	defaultRate      = 0.5
	defaultMinCalls  = 20
	defaultWindow    = 10 * time.Second
	defaultOpenFor   = 10 * time.Second
	defaultJitter    = 0.2
	defaultProbes    = 1
	maxProbes        = 1000
	minWindow        = 10 * time.Millisecond
	maxDuration      = 24 * time.Hour
	maxConsecutive   = 1 << 30
	maxMinCalls      = 1 << 30
	rejectedErrorMsg = "circuit breaker is open"
)

// ErrInvalid is wrapped by every configuration error from this package.
var ErrInvalid = errors.New("breaker: invalid configuration")

// ErrOpen is returned without calling the operation when the breaker rejects a call. It advises
// failure.ClassPermanent: this layer is shedding, and retrying here makes it worse.
var ErrOpen error = &openError{}

type openError struct{}

func (*openError) Error() string { return rejectedErrorMsg }

// RetryAdvice implements failure.Adviser.
func (*openError) RetryAdvice() failure.Advice { return failure.Advice{Class: failure.ClassPermanent} }

// Stage is the circuit breaker. It is safe for concurrent use; its state is shared by every call.
type Stage struct {
	name       string
	cfg        config
	classifier failure.Classifier

	// adm is the lock-free admission word, republished under mu after every step: the machine's generation in
	// the upper bits and, in bit 0, whether a call arriving now is admitted without touching the machine (it is
	// closed and no ramp is configured). A stale read only makes a call run in the generation it was admitted
	// in, which the machine already ignores once the state has moved on.
	adm atomic.Uint64
	// rejectUntil is, while the breaker is open, the monotonic time (resilience.Mono) before which every call
	// is rejected; zero otherwise. Reading it spares the lock on the rejection path.
	rejectUntil atomic.Int64

	mu sync.Mutex
	m  *machine
}

// Option configures a Stage.
type Option func(*Stage)

// WithName names the stage in events. The default is "breaker".
func WithName(name string) Option { return func(s *Stage) { s.name = name } }

// WithFailureRate trips the breaker when at least rate (in (0, 1]) of the calls in the last window failed,
// once the window holds at least minCalls calls. The default, if no trip condition is given, is
// WithFailureRate(0.5, 20, 10s). Slow-call detection uses the same window and minCalls.
func WithFailureRate(rate float64, minCalls int, window time.Duration) Option {
	return func(s *Stage) {
		s.cfg.rate, s.cfg.rateOn, s.cfg.minCalls, s.cfg.window = rate, true, minCalls, window
	}
}

// WithConsecutiveFailures trips the breaker after n failures in a row.
func WithConsecutiveFailures(n int) Option { return func(s *Stage) { s.cfg.consecutive = n } }

// WithSlowCall counts a call that takes at least threshold as slow and trips the breaker when at least rate
// (in (0, 1]) of the calls in the window are slow.
func WithSlowCall(threshold time.Duration, rate float64) Option {
	return func(s *Stage) { s.cfg.slowAfter, s.cfg.slowRate = threshold, rate }
}

// WithOpenFor sets the base open period and the jitter, a fraction in [0, 1): each open period is drawn
// uniformly from [d*(1-jitter), d*(1+jitter)]. A failed probe doubles d, up to eight times the base. The
// default is 10s with jitter 0.2.
func WithOpenFor(base time.Duration, jitter float64) Option {
	return func(s *Stage) { s.cfg.openBase, s.cfg.jitter = base, jitter }
}

// WithProbes sets how many calls the half-open breaker admits, and how many must succeed to close it. The
// default is 1.
func WithProbes(n int) Option { return func(s *Stage) { s.cfg.probes = n } }

// WithRamp makes a breaker that just closed admit a rising share of calls over d, from 10% to all, so a
// recovered dependency is not hit with full load at once. The default is no ramp.
func WithRamp(d time.Duration) Option { return func(s *Stage) { s.cfg.ramp = d } }

// WithClassifier sets how errors are judged. A Permanent or Benign error is ignored, anything else is a
// failure. The default is failure.Default.
func WithClassifier(c failure.Classifier) Option { return func(s *Stage) { s.classifier = c } }

// New builds a circuit breaker. It returns an error for invalid configuration and never clamps silently.
func New(opts ...Option) (*Stage, error) {
	s := &Stage{
		name:       "breaker",
		classifier: failure.Default,
		cfg: config{
			minCalls: defaultMinCalls,
			window:   defaultWindow,
			openBase: defaultOpenFor,
			jitter:   defaultJitter,
			probes:   defaultProbes,
		},
	}
	for _, o := range opts {
		o(s)
	}
	if s.cfg.consecutive == 0 && s.cfg.slowAfter == 0 && !s.cfg.rateOn {
		s.cfg.rate, s.cfg.rateOn = defaultRate, true
	}
	if err := s.validate(); err != nil {
		return nil, err
	}
	s.cfg.openBackoff = backoff.Exponential(s.cfg.openBase, 2).Cap(maxOpenFactor * s.cfg.openBase)
	s.m = newMachine(&s.cfg, randx.Int64N)
	s.publish()
	return s, nil
}

// Must returns s, or panics if err is not nil. It is meant for package-level variables.
func Must(s *Stage, err error) *Stage {
	if err != nil {
		panic(err)
	}
	return s
}

func (s *Stage) validate() error {
	if s.classifier == nil {
		return fmt.Errorf("%w: classifier is nil", ErrInvalid)
	}
	if err := s.validateTrip(); err != nil {
		return err
	}
	return s.validateRecovery()
}

// validateTrip checks the conditions that open the breaker.
func (s *Stage) validateTrip() error {
	c := &s.cfg
	switch {
	case c.rateOn && !(c.rate > 0 && c.rate <= 1):
		return fmt.Errorf("%w: failure rate must be in (0, 1], got %v", ErrInvalid, c.rate)
	case c.minCalls < 1 || c.minCalls > maxMinCalls:
		return fmt.Errorf("%w: min calls must be in [1, %d], got %d", ErrInvalid, maxMinCalls, c.minCalls)
	case c.window < minWindow || c.window > maxDuration:
		return fmt.Errorf("%w: window must be in [%v, %v], got %v", ErrInvalid, minWindow, maxDuration, c.window)
	case c.consecutive < 0 || c.consecutive > maxConsecutive:
		return fmt.Errorf("%w: consecutive failures must be in [1, %d], got %d", ErrInvalid, maxConsecutive, c.consecutive)
	case c.slowAfter < 0 || c.slowAfter > maxDuration:
		return fmt.Errorf("%w: slow-call threshold must be in (0, %v], got %v", ErrInvalid, maxDuration, c.slowAfter)
	case c.slowAfter > 0 && !(c.slowRate > 0 && c.slowRate <= 1):
		return fmt.Errorf("%w: slow-call rate must be in (0, 1], got %v", ErrInvalid, c.slowRate)
	}
	return nil
}

// validateRecovery checks how the breaker reopens and recovers.
func (s *Stage) validateRecovery() error {
	c := &s.cfg
	switch {
	case c.openBase <= 0 || c.openBase > maxDuration:
		return fmt.Errorf("%w: open period must be in (0, %v], got %v", ErrInvalid, maxDuration, c.openBase)
	case !(c.jitter >= 0 && c.jitter < 1):
		return fmt.Errorf("%w: jitter must be in [0, 1), got %v", ErrInvalid, c.jitter)
	case c.probes < 1 || c.probes > maxProbes:
		return fmt.Errorf("%w: probes must be in [1, %d], got %d", ErrInvalid, maxProbes, c.probes)
	case c.ramp < 0 || c.ramp > maxDuration:
		return fmt.Errorf("%w: ramp must be in [0, %v], got %v", ErrInvalid, maxDuration, c.ramp)
	}
	return nil
}

// State reports the current state. An open breaker whose period has ended stays Open until the next call
// arrives, because nothing runs between calls.
func (s *Stage) State() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m.state
}

// Describe implements resilience.Stage.
func (s *Stage) Describe() resilience.Description {
	c := &s.cfg
	var parts []string
	if c.rateOn {
		parts = append(parts, fmt.Sprintf("trips at %.0f%% failures over %v (min %d calls)", c.rate*100, c.window, c.minCalls))
	}
	if c.consecutive > 0 {
		parts = append(parts, fmt.Sprintf("trips after %d consecutive failures", c.consecutive))
	}
	if c.slowAfter > 0 {
		parts = append(parts, fmt.Sprintf("trips at %.0f%% calls over %v", c.slowRate*100, c.slowAfter))
	}
	text := fmt.Sprintf("%s; open %v +/-%.0f%%, %d probe(s)", strings.Join(parts, ", "), c.openBase, c.jitter*100, c.probes)
	if c.ramp > 0 {
		text += fmt.Sprintf(", ramp %v", c.ramp)
	}
	return resilience.Description{Kind: "breaker", Multiplier: 1, Text: text}
}

// Wrap implements resilience.Stage.
func (s *Stage) Wrap(next resilience.Op) resilience.Op {
	return func(ctx context.Context, a resilience.Attempt) error { return s.run(ctx, a, next) }
}

// publish refreshes the lock-free words from the machine. The caller holds mu.
func (s *Stage) publish() {
	m := s.m
	v := m.gen << 1
	if m.state == Closed && s.cfg.ramp == 0 {
		v |= 1
	}
	s.adm.Store(v)
	if m.state == Open {
		s.rejectUntil.Store(int64(m.openUntil.Sub(resilience.At(0))))
	} else {
		s.rejectUntil.Store(0)
	}
}

// run is one call through the stage. Nothing here allocates.
func (s *Stage) run(ctx context.Context, a resilience.Attempt, next resilience.Op) error {
	t0 := a.Began() // the first attempt starts when the call did: no second clock read
	if t0 == 0 || a.Retry != 0 || a.Hedged {
		t0 = resilience.Mono()
	}
	var gen uint64
	if v := s.adm.Load(); v&1 != 0 {
		gen = v >> 1 // closed, no ramp: admitting changes nothing in the machine
	} else {
		if until := s.rejectUntil.Load(); until != 0 && int64(t0) < until {
			a.Emit(ctx, resilience.Event{Kind: resilience.Rejected, Stage: s.name, Err: ErrOpen})
			return ErrOpen
		}
		s.mu.Lock()
		act := s.m.step(resilience.At(t0), event{kind: evAdmit})
		if act.moved {
			s.publish()
		}
		s.mu.Unlock()
		s.transitioned(ctx, a, act)
		if !act.admit {
			a.Emit(ctx, resilience.Event{Kind: resilience.Rejected, Stage: s.name, Err: ErrOpen})
			return ErrOpen
		}
		gen = act.gen
	}
	reported := false
	defer func() {
		if !reported { // next panicked: release a probe slot without counting
			s.finish(ctx, a, gen, ignored, false, resilience.Mono())
		}
	}()
	err := next(ctx, a)
	reported = true
	o := s.judge(ctx, err)
	t1 := t0
	if o != success || s.cfg.slowAfter > 0 {
		t1 = resilience.Mono() // a success without slow-call tracking is counted at admission time: one clock read saved
	}
	s.finish(ctx, a, gen, o, s.cfg.slowAfter > 0 && t1-t0 >= s.cfg.slowAfter, t1)
	return err
}

func (s *Stage) finish(ctx context.Context, a resilience.Attempt, gen uint64, o outcome, slow bool, now time.Duration) {
	s.mu.Lock()
	act := s.m.step(resilience.At(now), event{kind: evDone, gen: gen, outcome: o, slow: slow})
	if act.moved {
		s.publish()
	}
	s.mu.Unlock()
	s.transitioned(ctx, a, act)
}

func (s *Stage) transitioned(ctx context.Context, a resilience.Attempt, act action) {
	if act.moved {
		a.Emit(ctx, resilience.Event{Kind: resilience.BreakerTransition, Stage: s.name, From: uint8(act.from), To: uint8(act.to)})
	}
}

// judge says what a finished call tells about the dependency.
func (s *Stage) judge(ctx context.Context, err error) outcome {
	if err == nil {
		return success
	}
	if ctx.Err() != nil && !errors.Is(context.Cause(ctx), failure.ErrAttemptTimeout) {
		return ignored // the caller, an outer stage or a hedge ended the call; not the dependency's doing
	}
	adv := s.classifier(err)
	switch {
	case adv.Benign:
		return ignored
	case errors.Is(err, context.DeadlineExceeded):
		return failed // the context is alive, so a deadline was the dependency's own: too slow
	case adv.Class == failure.ClassPermanent:
		return ignored // a bad request or a local rejection says nothing about the dependency's health
	}
	return failed
}

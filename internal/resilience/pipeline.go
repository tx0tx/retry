package resilience

import (
	"context"
	"reflect"
	"slices"
)

// defaultMaxAmplification is the largest worst-case product of attempt multipliers New accepts.
const defaultMaxAmplification = 6

// kindAttemptTimeout is the Description.Kind of a per-attempt timeout stage.
const kindAttemptTimeout = "timeout.attempt"

type settings struct {
	observer      Observer
	allowStacking bool
}

// Option configures a Pipeline.
type Option func(*settings)

// WithObserver sends the pipeline's events to o.
func WithObserver(o Observer) Option { return func(s *settings) { s.observer = o } }

// AllowStacking lifts the cap on the worst-case product of attempt multipliers when two or more stages start
// attempts (6 by default), for pipelines that really mean to stack retry and hedging.
func AllowStacking() Option { return func(s *settings) { s.allowStacking = true } }

// Pipeline is the composed, validated, immutable result. Build one per dependency at startup and share it:
// that is where budgets and breaker state live.
type Pipeline struct {
	op          Op
	stages      []Stage
	obs         *observerGuard
	maxAttempts int
}

// New composes stages, outermost first, and validates the result. It fails when:
//   - a stage is nil or the same stage value appears twice;
//   - two or more stages start attempts and the worst-case product exceeds 6 (see AllowStacking);
//   - a per-attempt timeout sits outside every stage that starts more than one attempt, where it would be an
//     overall timeout in disguise.
func New(stages ...Stage) (*Pipeline, error) { return NewWith(nil, stages...) }

// NewWith is New with options; Go has no variadic parameter that mixes stages and options.
func NewWith(opts []Option, stages ...Stage) (*Pipeline, error) {
	var cfg settings
	for _, o := range opts {
		o(&cfg)
	}
	maxAttempts, err := validate(stages, cfg.allowStacking)
	if err != nil {
		return nil, err
	}
	p := &Pipeline{stages: append([]Stage(nil), stages...), maxAttempts: maxAttempts}
	if cfg.observer != nil {
		p.obs = &observerGuard{o: cfg.observer}
	}
	p.op = terminal
	for _, s := range slices.Backward(stages) {
		p.op = s.Wrap(p.op)
	}
	return p, nil
}

// Must returns p, or panics if err is not nil. It is meant for package-level variables.
func Must(p *Pipeline, err error) *Pipeline {
	if err != nil {
		panic(err)
	}
	return p
}

func validate(stages []Stage, allowStacking bool) (int, error) {
	seen := make(map[uintptr]int)
	product, multipliers := 1, 0
	for i, s := range stages {
		if s == nil {
			return 0, invalid("stage %d is nil", i+1)
		}
		if v := reflect.ValueOf(s); v.Kind() == reflect.Pointer {
			if j, dup := seen[v.Pointer()]; dup {
				return 0, invalid("stage %d is the same value as stage %d", i+1, j+1)
			}
			seen[v.Pointer()] = i
		}
		d := s.Describe()
		if d.Kind == kindAttemptTimeout && multipliers == 0 && multipliesAfter(stages[i+1:]) {
			return 0, invalid("stage %d (per-attempt timeout) is outside the stage that makes the attempts", i+1)
		}
		if d.Multiplier > 1 {
			if multipliers > 0 && d.Guarded {
				continue // the nesting guard makes it single-shot here
			}
			product *= d.Multiplier
			multipliers++
		}
	}
	if multipliers > 1 && product > defaultMaxAmplification && !allowStacking {
		return 0, invalid("worst case is %d attempts per call, above %d; pass AllowStacking to accept it",
			product, defaultMaxAmplification)
	}
	return product, nil
}

func multipliesAfter(stages []Stage) bool {
	for _, s := range stages {
		if s != nil && s.Describe().Multiplier > 1 {
			return true
		}
	}
	return false
}

func (p *Pipeline) start(c caller) Attempt {
	return Attempt{Number: 1, obs: p.obs, call: c, began: Mono()}
}

// Run calls fn through the stages. fn must not be nil. It is the non-generic form, usable behind an interface
// such as interface{ Run(context.Context, func(context.Context) error) error }.
func (p *Pipeline) Run(ctx context.Context, fn func(context.Context) error) error {
	return p.op(ctx, p.start(runCall(fn)))
}

// RunAttempt is Run for functions that need the Attempt, for example to send the attempt number on the wire.
func (p *Pipeline) RunAttempt(ctx context.Context, fn Op) error {
	return p.op(ctx, p.start(opCall(fn)))
}

// Do calls fn through the stages and returns its result. On failure the result is the zero value. The value
// never passes through the stages; they see only the error.
func (p *Pipeline) Do[T any](ctx context.Context, fn func(context.Context) (T, error)) (T, error) {
	c := &doCall[T]{fn: fn}
	if err := p.op(ctx, p.start(c)); err != nil {
		var zero T
		return zero, err
	}
	return c.out, nil
}

// MaxAttempts is the worst-case number of calls to fn per Run, the product across stages.
func (p *Pipeline) MaxAttempts() int { return p.maxAttempts }

// Explain describes the stages and bounds without making a call.
func (p *Pipeline) Explain() string { return explain(p.stages, p.maxAttempts) }

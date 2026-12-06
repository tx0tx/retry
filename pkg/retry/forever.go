package retry

import (
	"context"
	"time"

	"github.com/tx0tx/retry/internal/failure"
)

// Forever keeps fn running until ctx ends, for long-lived work that must come back after every failure: a
// queue consumer, a watch, a connection that reconnects for the life of the process. It is the one place in
// the package with no limit on attempts, because there is nothing to give up to.
//
// Whenever fn returns an error, Forever waits and calls it again. The wait follows the Backoff option (the
// default is Backoff(100*time.Millisecond, 10*time.Second); NoBackoff waits not at all) and grows with
// consecutive failures. A run that lasted at least StableAfter counts as healthy and starts the sequence
// again, so a consumer that worked for an hour comes back after the first wait, not the twentieth. An error
// marked with After waits at least its hint, in full: a loop that never gives up has no reason to refuse a
// long Retry-After.
//
// Forever returns nil when fn does, which is how fn says it is done; fn's error when it is marked Permanent;
// and ctx.Err() when ctx ends. If ctx is already done, fn never runs.
//
// Only Backoff, NoBackoff and StableAfter apply to Forever; it panics on any other option, and on an invalid
// one, as New does.
func Forever(ctx context.Context, fn func(ctx context.Context) error, opts ...Option) error {
	l := loop{c: foreverConfig(opts)}
	defer l.stop()
	for {
		if err := ctx.Err(); err != nil {
			return err //nolint:wrapcheck // callers compare against their context's own error
		}
		start := time.Now()
		err := fn(ctx)
		if err == nil {
			return nil
		}
		adv := classify(err)
		if adv.Class == failure.ClassPermanent {
			return err
		}
		l.wait(ctx, adv, time.Since(start))
	}
}

// loop is the state of one Forever call between runs.
type loop struct {
	c        config
	timer    *time.Timer
	failures int
	prev     time.Duration
}

// wait sleeps after a failed run that lasted ran, or until ctx ends.
func (l *loop) wait(ctx context.Context, adv failure.Advice, ran time.Duration) {
	if l.c.stableAfter > 0 && ran >= l.c.stableAfter {
		l.failures, l.prev = 0, 0
	}
	d := max(l.c.backoff.Delay(l.failures, l.prev), 0)
	switch {
	case adv.After > 0 && adv.Exact:
		d = adv.After
	case adv.After > 0:
		d = max(d, adv.After)
	}
	l.failures++
	l.prev = d
	if d <= 0 || ctx.Err() != nil {
		return
	}
	if l.timer == nil {
		l.timer = time.NewTimer(d)
	} else {
		l.timer.Reset(d)
	}
	select {
	case <-ctx.Done():
	case <-l.timer.C:
	}
}

func (l *loop) stop() {
	if l.timer != nil {
		l.timer.Stop()
	}
}

// StableAfter makes a run of Forever that lasted at least d count as healthy, so the next failure waits no
// longer than the first one did. The default, zero, never resets the backoff. It applies only to Forever.
func StableAfter(d time.Duration) Option {
	return func(c *config) {
		if d < 0 {
			c.failf("retry.StableAfter: must not be negative, got %v", d)
			return
		}
		c.stableAfter = d
	}
}

// foreverConfig applies opts for Forever and panics on an invalid option or one that does not apply.
func foreverConfig(opts []Option) config {
	var c config
	for _, o := range opts {
		if o == nil {
			c.failf("nil Option")
			break
		}
		o(&c)
	}
	if c.err == nil && c.hasPolicyOptions() {
		c.failf("only Backoff, NoBackoff and StableAfter apply")
	}
	if c.err != nil {
		panic("retry.Forever: " + c.err.Error())
	}
	if c.backoff == nil {
		c.backoff = defaultBackoff()
	}
	return c
}

// hasPolicyOptions reports whether an option other than Backoff, NoBackoff and StableAfter was given.
func (c *config) hasPolicyOptions() bool {
	return c.name != "" || c.attempts != 0 || c.classifier != nil || c.budget != nil || c.ratio != 0 ||
		c.maxElapsed != 0 || c.maxHinted != 0 || c.nested != nestOnce || c.timeout != 0 || c.breaker != nil ||
		c.bulkhead != nil || c.hedgeSet || c.idemp || c.stacking || len(c.observers) > 0
}

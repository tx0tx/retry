package bulkhead

// event is the input of step.
type event uint8

const (
	evAcquire event = iota // a call wants a slot
	evRelease              // a call holding a slot finished
	evAbandon              // a queued call gave up (deadline, cancellation) without getting a slot
)

// action is the output of step.
type action uint8

const (
	actNone    action = iota // nothing to do (an abandon or release with nothing to account for)
	actRun                   // acquire: take a slot and run
	actWait                  // acquire: join the queue
	actShed                  // acquire: reject, the limit and the queue are both full
	actHandoff               // release: pass the freed slot to the oldest queued call
	actFree                  // release: the slot is free
)

// machine is the bulkhead's pure core: the counts that decide admission, with no queue identities, clock or
// goroutines. The stage keeps the FIFO of waiters and applies the actions. Not safe for concurrent use.
//
// Invariants: 0 <= inflight <= limit, 0 <= waiting <= queue, and waiting > 0 implies inflight == limit (a slot is
// never idle while a call waits).
type machine struct {
	limit, queue      int
	inflight, waiting int
}

func (m *machine) step(ev event) action {
	switch ev {
	case evAcquire:
		switch {
		case m.inflight < m.limit:
			m.inflight++
			return actRun
		case m.waiting < m.queue:
			m.waiting++
			return actWait
		}
		return actShed
	case evRelease:
		if m.inflight == 0 {
			return actNone
		}
		if m.waiting > 0 {
			m.waiting-- // the slot stays taken: it passes to the waiter
			return actHandoff
		}
		m.inflight--
		return actFree
	case evAbandon:
		if m.waiting > 0 {
			m.waiting--
		}
	}
	return actNone
}

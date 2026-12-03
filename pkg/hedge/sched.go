package hedge

// schedEvent is the input of sched.step.
type schedEvent uint8

const (
	evTimer     schedEvent = iota // the hedge delay passed with no result
	evTransient                   // an attempt failed with an error worth repeating
	evFatal                       // an attempt failed in a way that ends the call (or panicked)
	evSuccess                     // an attempt succeeded
	evLoser                       // an attempt finished after the call was decided
	evDenied                      // the budget refused a launch the scheduler asked for
	evStop                        // the caller's context ended: launch nothing more
)

// schedAction is the output of sched.step.
type schedAction uint8

const (
	actNone         schedAction = iota
	actLaunch                   // start another attempt, if the budget allows; then call sched.launch
	actCancelOthers             // the call is decided: cancel every other attempt
)

// sched is the pure core of the hedge stage: when to launch another attempt and when the call is decided. It
// knows only counts. Not safe for concurrent use; one lives on the stack of each call.
//
// Invariants: 0 <= inflight <= launched <= max; once decided, step never returns actLaunch; actCancelOthers is
// returned at most once.
type sched struct {
	max      int
	launched int  // attempts started, including the first
	inflight int  // attempts started and not finished
	decided  bool // a success or a fatal failure settled the call
	noMore   bool // no further attempt will be launched (budget refused, or the caller's context ended)
}

// canLaunch reports whether another attempt may still be started.
func (s *sched) canLaunch() bool { return !s.decided && !s.noMore && s.launched < s.max }

// launch records the start of an attempt.
func (s *sched) launch() {
	s.launched++
	s.inflight++
}

func (s *sched) step(ev schedEvent) schedAction {
	switch ev {
	case evTimer:
		if s.canLaunch() {
			return actLaunch
		}
	case evTransient:
		s.inflight--
		if s.canLaunch() {
			return actLaunch
		}
	case evFatal, evSuccess:
		s.inflight--
		if !s.decided {
			s.decided = true
			return actCancelOthers
		}
	case evLoser:
		s.inflight--
	case evDenied, evStop:
		s.noMore = true
	}
	return actNone
}

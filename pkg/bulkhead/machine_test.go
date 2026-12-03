package bulkhead

import "testing"

func TestMachineAdmission(t *testing.T) {
	tests := []struct {
		name   string
		limit  int
		queue  int
		events []event
		want   []action
	}{
		{"calls under the limit run", 2, 0, []event{evAcquire, evAcquire}, []action{actRun, actRun}},
		{"a call over the limit with no queue is shed", 1, 0, []event{evAcquire, evAcquire}, []action{actRun, actShed}},
		{"a call over the limit joins the queue", 1, 1, []event{evAcquire, evAcquire}, []action{actRun, actWait}},
		{"a full queue sheds", 1, 1, []event{evAcquire, evAcquire, evAcquire}, []action{actRun, actWait, actShed}},
		{"a release with nobody waiting frees the slot", 1, 1, []event{evAcquire, evRelease, evAcquire}, []action{actRun, actFree, actRun}},
		{"a release with a waiter hands the slot over", 1, 1, []event{evAcquire, evAcquire, evRelease, evAcquire}, []action{actRun, actWait, actHandoff, actWait}},
		{"an abandoned wait frees a queue place", 1, 1, []event{evAcquire, evAcquire, evAbandon, evAcquire}, []action{actRun, actWait, actNone, actWait}},
		{"a release with nothing held changes nothing", 1, 0, []event{evRelease, evAcquire}, []action{actNone, actRun}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := machine{limit: tt.limit, queue: tt.queue}
			for i, ev := range tt.events {
				if got := m.step(ev); got != tt.want[i] {
					t.Errorf("event %d (%d): action %d, want %d", i, ev, got, tt.want[i])
				}
			}
		})
	}
}

// FuzzMachineKeepsItsInvariants drives the machine with random legal sequences and compares it with a model that
// tracks every call by identity.
func FuzzMachineKeepsItsInvariants(f *testing.F) {
	f.Add(uint8(2), uint8(2), []byte{0, 0, 0, 0, 1, 1, 2, 0, 1, 1, 1})
	f.Add(uint8(1), uint8(0), []byte{0, 0, 1, 0, 1})
	f.Fuzz(func(t *testing.T, limit, queue uint8, script []byte) {
		lim, q := int(limit%8)+1, int(queue%8)
		m := &machine{limit: lim, queue: q}
		var running, waiting []int // call ids, waiting is FIFO
		next := 0
		for _, b := range script {
			switch b % 3 {
			case 0:
				id := next
				next++
				switch got := m.step(evAcquire); {
				case len(running) < lim:
					if got != actRun {
						t.Fatalf("free slot: action %d, want run", got)
					}
					running = append(running, id)
				case len(waiting) < q:
					if got != actWait {
						t.Fatalf("free queue place: action %d, want wait", got)
					}
					waiting = append(waiting, id)
				default:
					if got != actShed {
						t.Fatalf("all full: action %d, want shed", got)
					}
				}
			case 1:
				if len(running) == 0 {
					continue
				}
				i := int(b>>2) % len(running)
				running = append(running[:i], running[i+1:]...)
				got := m.step(evRelease)
				if len(waiting) > 0 {
					if got != actHandoff {
						t.Fatalf("release with waiters: action %d, want handoff", got)
					}
					running = append(running, waiting[0])
					waiting = waiting[1:]
				} else if got != actFree {
					t.Fatalf("release without waiters: action %d, want free", got)
				}
			case 2:
				if len(waiting) == 0 {
					continue
				}
				i := int(b>>2) % len(waiting)
				waiting = append(waiting[:i], waiting[i+1:]...)
				m.step(evAbandon)
			}
			if m.inflight != len(running) || m.waiting != len(waiting) {
				t.Fatalf("machine (%d running, %d waiting), model (%d, %d)", m.inflight, m.waiting, len(running), len(waiting))
			}
			if m.inflight > lim || m.waiting > q || (m.waiting > 0 && m.inflight != lim) {
				t.Fatalf("invariant broken: %+v", *m)
			}
		}
	})
}

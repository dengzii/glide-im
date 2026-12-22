package gate

import "time"

// Clock abstracts time so heartbeat and credential-expiry logic can be tested
// deterministically with a fake clock instead of real sleeps.
type Clock interface {
	Now() time.Time
	// NewTimer returns a one-shot timer that fires after d.
	NewTimer(d time.Duration) Timer
}

// Timer abstracts a one-shot timer (a subset of *time.Timer).
type Timer interface {
	C() <-chan time.Time
	Stop() bool
	Reset(d time.Duration) bool
}

// realClock is the production Clock backed by the runtime timers.
//
// Backend choice (measured): Go's runtime timers (1.14+) are per-P sharded and
// very cheap to Stop/Reset, which is exactly the heartbeat hot path (reschedule
// on every message). A hashed timing-wheel alternative was benchmarked and found
// slower for this reschedule-heavy pattern both single-goroutine and parallel
// (it pays a list-element allocation plus several mutex acquisitions per reset),
// and runtime timers need no per-timer goroutine. So time.Timer is the backend
// here; the whole codebase now uses runtime timers for scheduling.
type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) NewTimer(d time.Duration) Timer { return realTimer{t: time.NewTimer(d)} }

type realTimer struct{ t *time.Timer }

func (r realTimer) C() <-chan time.Time        { return r.t.C }
func (r realTimer) Stop() bool                 { return r.t.Stop() }
func (r realTimer) Reset(d time.Duration) bool { return r.t.Reset(d) }

// resetTimer safely resets a timer owned by the calling goroutine: stop it, drain
// a possibly-pending fire, then reset.
func resetTimer(t Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C():
		default:
		}
	}
	t.Reset(d)
}

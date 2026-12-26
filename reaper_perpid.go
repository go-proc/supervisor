//go:build openbsd || (darwin && perpid)

// The perpid tag builds this reaper on macOS too, for one purpose: Go has
// no race detector on OpenBSD, so its tests run under -race there.

package supervisor

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// wait4 and kill are seams over the system calls so the error paths of the
// drain loop can be driven deterministically in tests.
var (
	wait4 = syscall.Wait4
	kill  = syscall.Kill
)

// retryDelay is how long Run waits before looking again at the children it
// left unreaped because Events was full.
const retryDelay = 10 * time.Millisecond

// watcher is the set of children the per-PID reaper waits for. The value
// records that a PID was already reported as not being a child.
type watcher struct {
	mu    sync.Mutex
	pids  map[int]bool
	nudge chan struct{}
}

func newWatcher() watcher {
	return watcher{pids: make(map[int]bool), nudge: make(chan struct{}, 1)}
}

// watch registers a child to reap. The nudge covers a child that exited,
// and raised its SIGCHLD, before it was registered.
func (r *Reaper) watch(pid int) {
	r.w.mu.Lock()
	r.w.pids[pid] = false
	r.w.mu.Unlock()
	select {
	case r.w.nudge <- struct{}{}:
	default:
	}
}

// Run reaps the children the Supervisor started, one PID at a time, and
// never calls Wait4(-1): OpenBSD has no subreaper, so orphans go to
// init(8), and exits of children started elsewhere in this program (for
// instance through os/exec) stay theirs to collect. A program that is
// itself PID 1 on OpenBSD is not served by this reaper.
//
// Run blocks until ctx is cancelled, does a final pass, and closes Events.
// It must be called exactly once.
func (r *Reaper) Run(ctx context.Context) {
	defer close(r.events)
	sigCh := make(chan os.Signal, 4)
	signal.Notify(sigCh, syscall.SIGCHLD)
	defer signal.Stop(sigCh)

	var retry <-chan time.Time
	pass := func() {
		retry = nil
		if r.drain() {
			retry = time.After(retryDelay)
		}
	}
	pass()

	for {
		select {
		case <-ctx.Done():
			r.drain()
			return
		case <-sigCh:
			pass()
		case <-r.w.nudge:
			pass()
		case <-retry:
			pass()
		}
	}
}

// drain makes one non-blocking Wait4 per watched child. A child is only
// waited for while Events has room, so a full buffer leaves it a zombie for
// a later pass instead of losing its status; drain then returns true.
func (r *Reaper) drain() (deferred bool) {
	r.w.mu.Lock()
	defer r.w.mu.Unlock()
	for pid, reported := range r.w.pids {
		// drain is the only sender, so room seen here is still there below.
		if len(r.events) == cap(r.events) {
			return true
		}
		var ws syscall.WaitStatus
		var ru syscall.Rusage
		got, err := wait4(pid, &ws, syscall.WNOHANG, &ru)
		ev := Reaped{PID: pid}
		switch {
		case err == syscall.ECHILD && kill(pid, 0) != syscall.ESRCH:
			// Somebody else's child, still there: publishing an exit would
			// let the restart policy start a second copy.
			if !reported {
				r.w.pids[pid] = true
				r.log.Error("watched process is not a child: its exit cannot be seen", "pid", pid)
			}
			continue
		case err == syscall.ECHILD:
			r.log.Warn("watched child was reaped elsewhere, its status is lost", "pid", pid)
			ev.ExitStatus, ev.Unknown = -1, true
		case err != nil || got != pid:
			continue // still running, or interrupted: try again later
		default:
			ev.ExitStatus, ev.Signaled = ws.ExitStatus(), ws.Signaled()
			if ev.Signaled {
				ev.Signal = int(ws.Signal())
			}
		}
		delete(r.w.pids, pid)
		r.events <- ev
	}
	return false
}

//go:build openbsd

package supervisor

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"
)

// wait4 is a seam over syscall.Wait4 so the error paths of the drain loop
// can be driven deterministically in tests.
var wait4 = syscall.Wait4

// watcher is the set of children the OpenBSD reaper waits for.
type watcher struct {
	mu    sync.Mutex
	pids  map[int]struct{}
	nudge chan struct{}
}

func newWatcher() watcher {
	return watcher{pids: make(map[int]struct{}), nudge: make(chan struct{}, 1)}
}

// watch registers a child to reap. The nudge covers a child that exited,
// and raised its SIGCHLD, before it was registered.
func (r *Reaper) watch(pid int) {
	r.w.mu.Lock()
	r.w.pids[pid] = struct{}{}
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

	r.drain()

	for {
		select {
		case <-ctx.Done():
			r.drain()
			return
		case <-sigCh:
			r.drain()
		case <-r.w.nudge:
			r.drain()
		}
	}
}

// drain makes one non-blocking Wait4 per watched child.
func (r *Reaper) drain() {
	r.w.mu.Lock()
	defer r.w.mu.Unlock()
	for pid := range r.w.pids {
		var ws syscall.WaitStatus
		var ru syscall.Rusage
		got, err := wait4(pid, &ws, syscall.WNOHANG, &ru)
		if err == syscall.ECHILD {
			// Collected by someone else: there is no status to publish.
			delete(r.w.pids, pid)
			r.log.Warn("watched child was reaped elsewhere", "pid", pid)
			continue
		}
		if err != nil || got != pid {
			continue // still running, or interrupted: try again later
		}
		delete(r.w.pids, pid)
		ev := Reaped{PID: pid, ExitStatus: ws.ExitStatus(), Signaled: ws.Signaled()}
		if ev.Signaled {
			ev.Signal = int(ws.Signal())
		}
		select {
		case r.events <- ev:
		default:
			r.log.Warn("reaper events buffer full, dropping exit correlation", "pid", pid)
		}
	}
}

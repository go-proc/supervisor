package supervisor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"syscall"
	"time"
)

// Supervisor drives the lifecycle of a Spec's processes through a
// Runtime: it starts each one, correlates reaper exit events back to the
// process that owns them, applies the restart policy, and stops the set
// cleanly. It does not prepare the Runtime's targets (bundle unpacking,
// command resolution, …) — it receives ready-to-run descriptors.
type Supervisor struct {
	log    *slog.Logger
	rt     Runtime
	reaper *Reaper
	spec   *Spec

	mu       sync.Mutex
	states   map[string]*procState
	pidIndex map[int]string // runtime-reported pid → process ID
	stopped  bool           // Stop was called
	// abandoned: Stop returned with a start possibly still in flight.
	abandoned bool
}

// procState is guarded by Supervisor.mu.
type procState struct {
	spec      *Proc
	starts    int
	lastStart time.Time
	// lastExit is nil while there is something to wait for: a start in
	// flight, or a started process whose exit was not yet consumed.
	lastExit *Reaped
	pid      int
	starting bool // a start is in flight
	stopped  bool
	done     chan struct{}
}

// errStopped reports a start refused because Stop was called.
var errStopped = errors.New("supervisor stopped")

// New builds a Supervisor for spec, driving rt and consuming reaper. A
// nil log is replaced by a discard logger.
func New(log *slog.Logger, rt Runtime, reaper *Reaper, spec *Spec) *Supervisor {
	if log == nil {
		log = discardLogger()
	}
	return &Supervisor{
		log:      log,
		rt:       rt,
		reaper:   reaper,
		spec:     spec,
		states:   make(map[string]*procState, len(spec.Procs)),
		pidIndex: make(map[int]string),
	}
}

// Run starts every process and blocks until ctx is cancelled or all
// processes have exited with no further restart. It returns the first
// fatal error (a failed initial start, or ctx.Err on cancellation);
// per-process exits handled by the restart policy are not fatal.
func (s *Supervisor) Run(ctx context.Context) error {
	for i := range s.spec.Procs {
		p := &s.spec.Procs[i]
		st := &procState{spec: p, done: make(chan struct{})}
		s.mu.Lock()
		st.stopped = s.stopped
		s.states[p.ID] = st
		s.mu.Unlock()

		if err := s.startOne(ctx, st); errors.Is(err, errStopped) {
			close(st.done)
		} else if err != nil {
			return fmt.Errorf("start %s: %w", p.ID, err)
		}
	}

	go s.consumeReaper(ctx)

	for i := range s.spec.Procs {
		st := s.states[s.spec.Procs[i].ID]
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-st.done:
		}
	}
	return nil
}

// startOne creates, starts, and resolves the pid of one process, indexing
// it for reaper correlation.
func (s *Supervisor) startOne(ctx context.Context, st *procState) error {
	p := st.spec
	s.mu.Lock()
	if st.stopped {
		st.starting, st.lastExit = false, &Reaped{}
		s.mu.Unlock()
		return errStopped
	}
	st.starting, st.lastExit, st.pid = true, nil, 0
	s.mu.Unlock()
	started := false
	defer func() {
		if !started { // nothing was left running
			s.mu.Lock()
			st.starting, st.lastExit = false, &Reaped{}
			s.mu.Unlock()
		}
	}()

	s.log.Info("runtime create starting", "id", p.ID, "target", p.Target, "runtime", s.rt.Name())
	if err := s.rt.Create(ctx, p.ID, p.Target, Stdio{}); err != nil {
		return err
	}
	s.log.Info("runtime create done; starting", "id", p.ID)
	if err := s.rt.Start(ctx, p.ID); err != nil {
		_ = s.rt.Delete(ctx, p.ID)
		return err
	}
	started = true
	s.log.Info("runtime start done; resolving state", "id", p.ID)
	_, pid, err := s.rt.State(ctx, p.ID)
	if err != nil {
		s.log.Warn("state lookup after start failed", "id", p.ID, "err", err)
	}
	s.mu.Lock()
	st.pid = pid
	st.starting = false
	st.starts++
	st.lastStart = time.Now()
	if pid > 0 {
		s.pidIndex[pid] = p.ID
	}
	abandoned := s.abandoned
	s.mu.Unlock()
	// Registered after pidIndex, so the exit cannot arrive unowned.
	if pid > 0 {
		s.reaper.watch(pid)
	}
	s.log.Info("process started", "id", p.ID, "pid", pid, "starts", st.starts)
	if abandoned && (pid > 1 || pid == 0) {
		// Stop gave up waiting for this start; nothing else will.
		s.kill(context.WithoutCancel(ctx), []string{p.ID})
	}
	return nil
}

// consumeReaper correlates reaped pids to processes and applies each
// one's restart policy. Events for pids we do not own (untracked runtime
// helpers) are ignored — the reap already collected the zombie.
func (s *Supervisor) consumeReaper(ctx context.Context) {
	for ev := range s.reaper.Events() {
		s.mu.Lock()
		id, ok := s.pidIndex[ev.PID]
		if !ok {
			s.mu.Unlock()
			continue
		}
		delete(s.pidIndex, ev.PID)
		st := s.states[id]
		exit := ev
		st.lastExit = &exit
		// Decided under the lock that marks the exit, so Stop never sees
		// a gap between an exit and its restart.
		restart := s.shouldRestart(st, ev)
		if restart {
			st.starting, st.lastExit = true, nil
		}
		s.mu.Unlock()

		s.log.Info("process exited",
			"id", id, "pid", ev.PID, "exit", ev.ExitStatus, "signaled", ev.Signaled, "unknown", ev.Unknown)

		_ = s.rt.Delete(ctx, id)

		if restart {
			if err := s.startOne(ctx, st); err != nil {
				if !errors.Is(err, errStopped) {
					s.log.Error("restart failed", "id", id, "err", err)
				}
				close(st.done)
			}
			continue
		}
		close(st.done)
	}
}

// shouldRestart applies the process's RestartPolicy to an exit event.
func (s *Supervisor) shouldRestart(st *procState, ev Reaped) bool {
	if st.stopped {
		return false
	}
	switch st.spec.Restart {
	case RestartAlways:
		return true
	case RestartOnFailure:
		return ev.ExitStatus != 0 || ev.Signaled
	default:
		return false
	}
}

// Stop sends SIGTERM to every running process, waits up to grace, then
// SIGKILLs any survivors. A start in flight is waited for, so the process it
// creates is signalled too; only the end of ctx gives up on it, and that
// process is then killed as soon as it is up. A process whose exit was
// consumed is not signalled. Stop disables restart for the remainder of the
// Supervisor's life.
func (s *Supervisor) Stop(ctx context.Context, grace time.Duration) {
	s.mu.Lock()
	s.stopped = true
	for _, st := range s.states {
		st.stopped = true
	}
	s.mu.Unlock()

	termed := make(map[string]bool)
	deadline := time.After(grace)
	expired := false
	for {
		if s.allExited() {
			return
		}
		ids, starting := s.survivors(ctx)
		if expired && !starting {
			s.kill(ctx, ids)
			return
		}
		if !expired {
			for _, id := range ids {
				if termed[id] {
					continue
				}
				termed[id] = true
				if err := s.rt.Kill(ctx, id, "TERM"); err != nil && !errors.Is(err, syscall.ESRCH) {
					s.log.Warn("SIGTERM failed", "id", id, "err", err)
				}
			}
		}
		select {
		case <-ctx.Done():
			s.mu.Lock()
			s.abandoned = true
			s.mu.Unlock()
			ctx = context.WithoutCancel(ctx)
			ids, _ = s.survivors(ctx)
			s.kill(ctx, ids)
			return
		case <-deadline:
			expired = true
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// kill sends SIGKILL to every id.
func (s *Supervisor) kill(ctx context.Context, ids []string) {
	for _, id := range ids {
		if err := s.rt.Kill(ctx, id, "KILL"); err != nil && !errors.Is(err, syscall.ESRCH) {
			s.log.Warn("SIGKILL failed", "id", id, "err", err)
		}
	}
}

// allExited reports whether every supervised process has recorded an exit.
func (s *Supervisor) allExited() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, st := range s.states {
		if st.lastExit == nil {
			return false
		}
	}
	return true
}

// survivors returns, in Spec order, the ids of the processes that may be
// signalled, and reports whether a start is in flight. A pid the runtime could not tell after the start is
// asked for again. A process whose pid is 1 or lower is never signalled:
// such a pid names init, a process group or every process.
func (s *Supervisor) survivors(ctx context.Context) (ids []string, starting bool) {
	for _, p := range s.spec.Procs {
		s.mu.Lock()
		st := s.states[p.ID]
		if st == nil || st.starting || st.lastExit != nil {
			starting = starting || st != nil && st.starting
			s.mu.Unlock()
			continue
		}
		pid := st.pid
		s.mu.Unlock()

		if pid == 0 {
			_, found, err := s.rt.State(ctx, p.ID)
			s.mu.Lock()
			if err == nil && found > 1 && st.lastExit == nil && !st.starting && st.pid == 0 {
				st.pid, pid = found, found
				s.pidIndex[found] = p.ID
			}
			s.mu.Unlock()
			// Watched as startOne would have, or its exit is never seen.
			if pid > 0 {
				s.reaper.watch(pid)
			}
		}
		if pid > 1 {
			ids = append(ids, p.ID)
		}
	}
	return ids, starting
}

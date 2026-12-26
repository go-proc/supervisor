//go:build openbsd

package supervisor

import (
	"context"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"testing"
	"time"
)

func spawn(t *testing.T, script string) int {
	t.Helper()
	p, err := os.StartProcess("/bin/sh", []string{"sh", "-c", script}, &os.ProcAttr{})
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	pid := p.Pid
	if err := p.Release(); err != nil {
		t.Fatalf("release: %v", err)
	}
	return pid
}

func next(t *testing.T, r *Reaper) Reaped {
	t.Helper()
	select {
	case ev := <-r.Events():
		return ev
	case <-time.After(5 * time.Second):
		t.Fatal("no reap event")
		return Reaped{}
	}
}

func running(t *testing.T) *Reaper {
	t.Helper()
	r := NewReaper(nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return r
}

func TestOpenBSDReapsExitAndSignal(t *testing.T) {
	r := running(t)
	pid := spawn(t, "exit 3")
	r.watch(pid)
	if ev := next(t, r); ev.PID != pid || ev.ExitStatus != 3 || ev.Signaled {
		t.Fatalf("event = %+v", ev)
	}
	pid = spawn(t, "exec sleep 30")
	r.watch(pid)
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	if ev := next(t, r); ev.PID != pid || !ev.Signaled || ev.Signal != int(syscall.SIGKILL) || ev.ExitStatus != -1 {
		t.Fatalf("event = %+v", ev)
	}
}

// A child that exited before watch raised its SIGCHLD too early: only the
// nudge can collect it.
func TestOpenBSDReapsChildExitedBeforeWatch(t *testing.T) {
	r := running(t)
	pid := spawn(t, "exit 0")
	time.Sleep(300 * time.Millisecond)
	r.watch(pid)
	r.watch(pid) // a second nudge must not block
	if ev := next(t, r); ev.PID != pid || ev.ExitStatus != 0 {
		t.Fatalf("event = %+v", ev)
	}
}

// The reaper must leave alone the children it was not told about.
func TestOpenBSDDoesNotStealExecChildren(t *testing.T) {
	r := running(t)
	for range 20 {
		cmd := exec.Command("/bin/sh", "-c", "exit 0")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		pid := spawn(t, "exit 0")
		r.watch(pid)
		next(t, r)
		if err := cmd.Wait(); err != nil {
			t.Fatalf("os/exec child was taken: %v", err)
		}
	}
}

func TestOpenBSDDrainErrorsAndFullBuffer(t *testing.T) {
	orig := wait4
	t.Cleanup(func() { wait4 = orig })
	wait4 = func(pid int, ws *syscall.WaitStatus, _ int, _ *syscall.Rusage) (int, error) {
		switch pid {
		case 11:
			return -1, syscall.ECHILD
		case 12:
			return -1, syscall.EINTR
		case 13:
			return 0, nil
		}
		*ws = 0x0100
		return pid, nil
	}
	r := NewReaper(nil)
	for len(r.events) < cap(r.events) {
		r.events <- Reaped{}
	}
	for pid := 11; pid <= 14; pid++ {
		r.watch(pid)
	}
	r.drain()
	if len(r.w.pids) != 2 {
		t.Fatalf("watched = %v ; want 12 and 13 kept", r.w.pids)
	}
}

// execRuntime starts Target with sh -c and leaves the reaping to the Reaper.
type execRuntime struct {
	mu   sync.Mutex
	cmds map[string]string
	pids map[string]int
}

func (e *execRuntime) Name() string { return "exec" }
func (e *execRuntime) Create(_ context.Context, id, target string, _ Stdio) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cmds[id] = target
	return nil
}
func (e *execRuntime) Start(_ context.Context, id string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	p, err := os.StartProcess("/bin/sh", []string{"sh", "-c", e.cmds[id]}, &os.ProcAttr{})
	if err != nil {
		return err
	}
	e.pids[id] = p.Pid
	return p.Release()
}
func (e *execRuntime) State(_ context.Context, id string) (string, int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return "running", e.pids[id], nil
}
func (e *execRuntime) Kill(_ context.Context, id, sig string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := syscall.SIGTERM
	if sig == "KILL" {
		s = syscall.SIGKILL
	}
	return syscall.Kill(e.pids[id], s)
}
func (e *execRuntime) Delete(context.Context, string) error { return nil }

func TestOpenBSDSupervisorRestartsKilledProcess(t *testing.T) {
	rt := &execRuntime{cmds: map[string]string{}, pids: map[string]int{}}
	r := running(t)
	s := New(nil, rt, r, &Spec{Procs: []Proc{{ID: "svc", Target: "exec sleep 60", Restart: RestartAlways}}})
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- s.Run(ctx) }()

	pidOf := func() int {
		rt.mu.Lock()
		defer rt.mu.Unlock()
		return rt.pids["svc"]
	}
	waitFor(t, 5*time.Second, func() bool { return s.hasPID(pidOf()) })
	first := pidOf()
	if err := syscall.Kill(first, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, func() bool { p := pidOf(); return p != first && s.hasPID(p) })

	s.Stop(ctx, 5*time.Second)
	select {
	case <-errc:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after Stop")
	}
	cancel()
}

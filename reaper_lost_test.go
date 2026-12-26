//go:build openbsd || (darwin && perpid)

package supervisor

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

// waitingRuntime breaks the Runtime contract on purpose: it collects its
// own child before the Supervisor can watch it.
type waitingRuntime struct {
	execRuntime
	starts atomic.Int32
}

func (w *waitingRuntime) Start(_ context.Context, id string) error {
	p, err := os.StartProcess("/bin/sh", []string{"sh", "-c", "exit 0"}, &os.ProcAttr{})
	if err != nil {
		return err
	}
	w.mu.Lock()
	w.pids[id] = p.Pid
	w.mu.Unlock()
	w.starts.Add(1)
	_, err = p.Wait()
	return err
}

func TestOpenBSDRestartsProcessReapedElsewhere(t *testing.T) {
	rt := &waitingRuntime{execRuntime: execRuntime{cmds: map[string]string{}, pids: map[string]int{}}}
	r := running(t)
	s := New(nil, rt, r, &Spec{Procs: []Proc{{ID: "svc", Restart: RestartAlways}}})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = s.Run(ctx); close(done) }()
	t.Cleanup(func() { s.Stop(ctx, time.Second); cancel(); <-done })
	waitFor(t, 5*time.Second, func() bool { return rt.starts.Load() >= 3 })
}

// exitedChild starts a child and gives it time to become a zombie.
func exitedChild(t *testing.T) int {
	t.Helper()
	pid := spawn(t, "exit 5")
	time.Sleep(300 * time.Millisecond)
	return pid
}

func fill(r *Reaper) {
	for len(r.events) < cap(r.events) {
		r.events <- Reaped{}
	}
}

func TestOpenBSDFullBufferLeavesZombie(t *testing.T) {
	r := NewReaper(nil)
	fill(r)
	pid := exitedChild(t)
	r.watch(pid)
	// In a goroutine: a drain that sends anyway blocks, and must fail here.
	deferred := make(chan bool, 1)
	go func() { deferred <- r.drain() }()
	select {
	case d := <-deferred:
		if !d {
			t.Fatal("drain did not defer on a full buffer")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("drain blocked on a full buffer")
	}
	for len(r.events) > 0 {
		<-r.events
	}
	r.drain()
	if ev := next(t, r); ev.PID != pid || ev.ExitStatus != 5 {
		t.Fatalf("event = %+v", ev)
	}
}

// No further SIGCHLD comes: only the Reaper's own retry can publish it.
func TestOpenBSDRunRetriesAfterFullBuffer(t *testing.T) {
	r := NewReaper(nil)
	fill(r)
	pid := exitedChild(t)
	r.watch(pid)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	time.Sleep(100 * time.Millisecond)
	for range cap(r.events) {
		next(t, r)
	}
	if ev := next(t, r); ev.PID != pid || ev.ExitStatus != 5 {
		t.Fatalf("event = %+v", ev)
	}
}

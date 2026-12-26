package supervisor

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// run starts s.Run in the background; the returned channel yields its error.
func run(t *testing.T, s *Supervisor) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	errc := make(chan error, 1)
	go func() { errc <- s.Run(ctx) }()
	return errc
}

// stop calls s.Stop in the background; the returned channel closes when it
// returns.
func stop(s *Supervisor, grace time.Duration) <-chan struct{} {
	done := make(chan struct{})
	go func() { s.Stop(context.Background(), grace); close(done) }()
	return done
}

func mustClose(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return")
	}
}

// result returns what Run returned, failing the test if it does not return.
func result(t *testing.T, errc <-chan error) error {
	t.Helper()
	select {
	case err := <-errc:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
		return nil
	}
}

// pids makes a fake State hook that hands out the given pids in order.
func pids(list ...int) func(string) (string, int, error) {
	var n atomic.Int64
	return func(string) (string, int, error) {
		i := min(int(n.Add(1))-1, len(list)-1)
		return "running", list[i], nil
	}
}

// A process restarted once must be waited for again: one that ignores TERM
// gets KILL after the grace period.
func TestStop_AfterRestartKillsProcessIgnoringTERM(t *testing.T) {
	fake := &fakeRuntime{onState: pids(200, 201)}
	reaper := NewReaper(logger())
	s := New(logger(), fake, reaper, &Spec{Procs: []Proc{{ID: "a", Restart: RestartAlways}}})
	run(t, s)
	waitFor(t, time.Second, func() bool { return s.hasPID(200) })
	reaper.events <- Reaped{PID: 200, ExitStatus: 1}
	waitFor(t, time.Second, func() bool { return s.hasPID(201) })

	const grace = 200 * time.Millisecond
	begin := time.Now()
	mustClose(t, stop(s, grace))
	if got := time.Since(begin); got < grace {
		t.Errorf("Stop returned after %v; the restarted process has not exited", got)
	}
	if kl := fake.killList(); !slices.Equal(kl, []string{"a:TERM", "a:KILL"}) {
		t.Errorf("kills = %v; want [a:TERM a:KILL]", kl)
	}
}

// blockedRestart returns a supervisor whose restart of "a" is inside
// Runtime.Start until release is closed.
func blockedRestart(t *testing.T) (s *Supervisor, fake *fakeRuntime, reaper *Reaper, release chan struct{}) {
	t.Helper()
	var starts atomic.Int64
	entered := make(chan struct{})
	release = make(chan struct{})
	fake = &fakeRuntime{onState: pids(200, 201)}
	fake.onStart = func(string) error {
		if starts.Add(1) == 2 {
			close(entered)
			<-release
		}
		return nil
	}
	reaper = NewReaper(logger())
	s = New(logger(), fake, reaper, &Spec{Procs: []Proc{{ID: "a", Restart: RestartAlways}}})
	run(t, s)
	waitFor(t, time.Second, func() bool { return s.hasPID(200) })
	reaper.events <- Reaped{PID: 200, ExitStatus: 1}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no restart")
	}
	return s, fake, reaper, release
}

func TestStop_DuringRestartSignalsNewProcess(t *testing.T) {
	s, fake, reaper, release := blockedRestart(t)
	done := stop(s, time.Minute)
	select {
	case <-done:
		t.Fatal("Stop returned while a restart was in flight")
	case <-time.After(150 * time.Millisecond):
	}
	close(release)
	waitFor(t, time.Second, func() bool { return slices.Contains(fake.killList(), "a:TERM") })
	if !s.hasPID(201) {
		t.Fatal("TERM sent before the new process was up")
	}
	reaper.events <- Reaped{PID: 201}
	mustClose(t, done)
}

func TestStop_RestartOutlastingGraceIsKilled(t *testing.T) {
	s, fake, _, release := blockedRestart(t)
	done := stop(s, 20*time.Millisecond)
	select {
	case <-done:
		t.Fatal("Stop returned while a restart was in flight")
	case <-time.After(250 * time.Millisecond):
	}
	close(release)
	mustClose(t, done)
	if kl := fake.killList(); !slices.Contains(kl, "a:KILL") {
		t.Fatalf("kills = %v; want the new process killed", kl)
	}
}

// A context that ends releases Stop from a restart that never finishes.
func TestStop_ContextEndsWaitForHungRestart(t *testing.T) {
	s, _, _, release := blockedRestart(t)
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() { s.Stop(ctx, 10*time.Millisecond); close(done) }()
	mustClose(t, done)
}

func TestStop_NeverSignalsReapedProcess(t *testing.T) {
	fake := &fakeRuntime{onState: pids(100, 101)}
	reaper := NewReaper(logger())
	s := New(logger(), fake, reaper, &Spec{Procs: []Proc{{ID: "a"}, {ID: "b"}}})
	run(t, s)
	waitFor(t, time.Second, func() bool { return s.hasPID(101) })
	reaper.events <- Reaped{PID: 100}
	reaper.events <- Reaped{PID: 101}
	waitFor(t, time.Second, func() bool { return !s.hasPID(101) })
	mustClose(t, stop(s, time.Second))
	if kl := fake.killList(); len(kl) != 0 {
		t.Fatalf("kills = %v; both processes were already reaped", kl)
	}
}

func TestStop_NeverSignalsAfterFailedRestart(t *testing.T) {
	var creates atomic.Int64
	fake := &fakeRuntime{onState: pids(300), onCreate: func(string) error {
		if creates.Add(1) == 2 {
			return errors.New("relaunch boom")
		}
		return nil
	}}
	reaper := NewReaper(logger())
	s := New(logger(), fake, reaper, &Spec{Procs: []Proc{{ID: "a", Restart: RestartAlways}}})
	errc := run(t, s)
	waitFor(t, time.Second, func() bool { return s.hasPID(300) })
	reaper.events <- Reaped{PID: 300, ExitStatus: 1}
	if err := result(t, errc); err != nil {
		t.Fatal(err)
	}
	mustClose(t, stop(s, time.Second))
	if kl := fake.killList(); len(kl) != 0 {
		t.Fatalf("kills = %v; nothing is running", kl)
	}
}

// PIDs 1 and below name init, a process group or every process: a runtime
// reporting one must never be asked to signal it.
func TestStop_NeverSignalsPIDOneOrLower(t *testing.T) {
	for _, pid := range []int{1, 0, -1} {
		fake := &fakeRuntime{onState: pids(pid)}
		s := New(logger(), fake, NewReaper(nil), &Spec{Procs: []Proc{{ID: "a"}}})
		run(t, s)
		waitFor(t, time.Second, func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			return s.states["a"] != nil && s.states["a"].starts == 1
		})
		mustClose(t, stop(s, 10*time.Millisecond))
		if kl := fake.killList(); len(kl) != 0 {
			t.Errorf("pid %d: kills = %v; want none", pid, kl)
		}
	}
}

// A state lookup that failed right after the start is retried by Stop.
func TestStop_RetriesUnknownPID(t *testing.T) {
	fake := &fakeRuntime{onState: pids(0, 400)}
	s := New(logger(), fake, NewReaper(nil), &Spec{Procs: []Proc{{ID: "a"}}})
	run(t, s)
	waitFor(t, time.Second, func() bool { return fake.createCount() == 1 })
	waitFor(t, time.Second, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.states["a"].starts == 1
	})
	mustClose(t, stop(s, 10*time.Millisecond))
	if kl := fake.killList(); !slices.Equal(kl, []string{"a:TERM", "a:KILL"}) {
		t.Fatalf("kills = %v; want [a:TERM a:KILL]", kl)
	}
}

func TestStop_BeforeRunStartsNothing(t *testing.T) {
	fake := &fakeRuntime{}
	s := New(logger(), fake, NewReaper(nil), &Spec{Procs: []Proc{{ID: "a"}}})
	mustClose(t, stop(s, time.Second))
	if err := result(t, run(t, s)); err != nil {
		t.Fatal(err)
	}
	if n := fake.createCount(); n != 0 {
		t.Fatalf("creates = %d; want 0 after Stop", n)
	}
}

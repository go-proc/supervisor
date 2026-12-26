//go:build !linux && !openbsd && !(darwin && perpid)

package supervisor

import "context"

// watcher is empty where nothing is reaped.
type watcher struct{}

func newWatcher() watcher { return watcher{} }

func (r *Reaper) watch(int) {}

// Run is a no-op reaper on platforms other than Linux and OpenBSD. It blocks until ctx is cancelled and
// then closes Events, so cross-platform builds of code that wires a Reaper
// stay green — the supervisor simply never receives OS exit events here
// (tests feed the supervisor synthetic events directly). Run must be
// called exactly once.
func (r *Reaper) Run(ctx context.Context) {
	defer close(r.events)
	<-ctx.Done()
}

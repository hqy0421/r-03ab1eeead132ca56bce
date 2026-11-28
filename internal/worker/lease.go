// Package worker contains the worker-specific logic for job execution.
package worker

import (
	"context"
	"sync"
	"time"
)

// leaseWatchInterval is how often the guard checks whether the current lease
// has expired. It is deliberately coarse: the lease itself is on the order of
// minutes, and heartbeats move the boundary forward well before expiry.
const leaseWatchInterval = 500 * time.Millisecond

// leaseGuard tracks the moving boundary of a claimed execution's queue
// visibility lease. Heartbeats push the boundary forward; if it is ever
// reached without another successful heartbeat, the worker has lost its claim
// and must terminate the execution to avoid duplicate concurrent runs.
type leaseGuard struct {
	mu        sync.RWMutex
	expiresAt time.Time
	lostFlag  bool
	stopCh    chan struct{}
	stopped   chan struct{}
	hasLease  bool
}

// newLeaseGuard creates a guard seeded with the lease boundary returned at
// dequeue time. A zero time means no lease information is available and the
// guard never fires (older controller behavior).
func newLeaseGuard(initial time.Time) *leaseGuard {
	return &leaseGuard{
		expiresAt: initial,
		stopCh:    make(chan struct{}),
		stopped:   make(chan struct{}),
		hasLease:  !initial.IsZero(),
	}
}

// update records a new lease boundary from a successful heartbeat.
func (g *leaseGuard) update(expiresAt time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.expiresAt = expiresAt
}

// lost reports whether the lease boundary was reached without renewal.
func (g *leaseGuard) lost() bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.lostFlag
}

// stop terminates the background watcher.
func (g *leaseGuard) stop() {
	close(g.stopCh)
	<-g.stopped
}

// watch runs until stop() is called or the lease expires. On expiry it marks
// the lease lost and invokes onLost exactly once (typically cancelling the
// execution context).
func (g *leaseGuard) watch(execCtx context.Context, onLost func()) {
	defer close(g.stopped)

	if !g.hasLease {
		// Nothing to watch: keep the goroutine alive until stop.
		<-g.stopCh
		return
	}

	ticker := time.NewTicker(leaseWatchInterval)
	defer ticker.Stop()

	for {
		select {
		case <-g.stopCh:
			return
		case <-execCtx.Done():
			return
		case <-ticker.C:
			g.mu.RLock()
			expired := !g.hasLease || !time.Now().Before(g.expiresAt)
			g.mu.RUnlock()
			if expired {
				g.mu.Lock()
				g.lostFlag = true
				g.mu.Unlock()
				onLost()
				return
			}
		}
	}
}

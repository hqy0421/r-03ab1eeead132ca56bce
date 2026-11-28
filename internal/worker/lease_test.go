package worker

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestLeaseGuard_ZeroLeaseNeverFires(t *testing.T) {
	guard := newLeaseGuard(time.Time{})

	var lostCalls int32
	go guard.watch(context.Background(), func() {
		atomic.AddInt32(&lostCalls, 1)
	})

	// Give the watcher time to (incorrectly) fire.
	time.Sleep(3 * leaseWatchInterval)

	if atomic.LoadInt32(&lostCalls) != 0 {
		t.Fatal("guard without a lease must never fire")
	}
	if guard.lost() {
		t.Fatal("guard without a lease must not report lost")
	}

	guard.stop() // must unblock the idle watcher
}

func TestLeaseGuard_AlreadyExpiredFires(t *testing.T) {
	guard := newLeaseGuard(time.Now().Add(-time.Second))

	var lostCalls int32
	go guard.watch(context.Background(), func() {
		atomic.AddInt32(&lostCalls, 1)
	})

	deadline := time.Now().Add(3 * leaseWatchInterval)
	for time.Now().Before(deadline) {
		if guard.lost() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if !guard.lost() {
		t.Fatal("expected guard to report the lease lost after expiry")
	}
	if got := atomic.LoadInt32(&lostCalls); got != 1 {
		t.Fatalf("expected onLost to fire exactly once, got %d", got)
	}
	guard.stop()
}

func TestLeaseGuard_HeartbeatMovesBoundary(t *testing.T) {
	// Initial lease expires quickly.
	guard := newLeaseGuard(time.Now().Add(150 * time.Millisecond))

	var lostCalls int32
	go guard.watch(context.Background(), func() {
		atomic.AddInt32(&lostCalls, 1)
	})

	// Renew well before expiry, pushing the boundary far out.
	time.Sleep(50 * time.Millisecond)
	guard.update(time.Now().Add(1 * time.Hour))

	time.Sleep(4 * leaseWatchInterval)

	if guard.lost() {
		t.Fatal("lease must stay alive after a heartbeat extends it")
	}
	if got := atomic.LoadInt32(&lostCalls); got != 0 {
		t.Fatalf("onLost must not fire while renewals succeed, got %d calls", got)
	}

	// Renewal stopping and the boundary being reached must now fire exactly once.
	guard.update(time.Now().Add(-time.Second))
	deadline := time.Now().Add(3 * leaseWatchInterval)
	for time.Now().Before(deadline) {
		if guard.lost() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !guard.lost() {
		t.Fatal("expected guard to fire after the renewed lease expired")
	}
	if got := atomic.LoadInt32(&lostCalls); got != 1 {
		t.Fatalf("expected onLost exactly once, got %d", got)
	}
	guard.stop()
}

func TestLeaseGuard_ExecContextCancelStopsWatcher(t *testing.T) {
	guard := newLeaseGuard(time.Now().Add(1 * time.Hour))

	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan struct{})
	go func() {
		guard.watch(ctx, func() {})
		close(finished)
	}()

	cancel()
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("watcher did not stop when the execution context was canceled")
	}

	if guard.lost() {
		t.Fatal("cancellation is not a lease loss")
	}
}

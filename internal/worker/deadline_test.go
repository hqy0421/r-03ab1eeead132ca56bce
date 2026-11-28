package worker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jobplane/internal/store"
	"jobplane/internal/worker/runtime"
	"jobplane/pkg/api"

	"github.com/google/uuid"
)

// resultCapture records the terminal result the worker reports back to the
// (mocked) controller.
type resultCapture struct {
	mu     sync.Mutex
	reason string
	errMsg string
	calls  int
}

func (c *resultCapture) record(req api.ExecutionResultRequest) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	c.reason = req.Reason
	c.errMsg = req.Error
}

func (c *resultCapture) snapshot() (reason, errMsg string, calls int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reason, c.errMsg, c.calls
}

// newDeadlineTestAgent wires an agent to a mock controller that records result
// calls and serves a configurable heartbeat response.
func newDeadlineTestAgent(t *testing.T, rt runtime.Runtime, capture *resultCapture, heartbeatBody string) *Agent {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/result"):
			var req api.ExecutionResultRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			capture.record(req)
			w.WriteHeader(http.StatusOK)
		case strings.Contains(r.URL.Path, "/heartbeat"):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(heartbeatBody))
		case strings.Contains(r.URL.Path, "/logs"):
			w.WriteHeader(http.StatusAccepted)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)

	return New(rt, AgentConfig{
		ControllerURL:     server.URL,
		HeartbeatInterval: time.Hour, // effectively disable heartbeats by default
	}, nil)
}

func deadlineJobPayload(t *testing.T, defaultTimeoutSecs int) json.RawMessage {
	t.Helper()
	payload, err := json.Marshal(store.Job{
		ID:             uuid.New(),
		Image:          "test:latest",
		Command:        []string{"sleep"},
		DefaultTimeout: defaultTimeoutSecs,
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	return payload
}

// The headline requirement: with ~2s of deadline left, a job whose own timeout
// is much larger must be bounded by the deadline, never run for the full job
// timeout, and report reason=deadline.
func TestProcessItem_DeadlineTruncatesJobTimeout(t *testing.T) {
	capture := &resultCapture{}
	var startCount int32
	var capturedOpts runtime.StartOptions

	rt := &MockRuntime{
		StartFunc: func(ctx context.Context, opts runtime.StartOptions) (runtime.Handle, error) {
			atomic.AddInt32(&startCount, 1)
			capturedOpts = opts
			return &MockHandle{
				WaitFunc: func(ctx context.Context) (runtime.ExitResult, error) {
					<-ctx.Done()
					return runtime.ExitResult{ExitCode: -1, Error: ctx.Err()}, ctx.Err()
				},
			}, nil
		},
	}

	agent := newDeadlineTestAgent(t, rt, capture, "")
	execID := uuid.New()
	deadline := time.Now().Add(800 * time.Millisecond)

	start := time.Now()
	agent.processItem(context.Background(), api.DequeuedExecution{
		ExecutionID:    execID,
		Payload:        deadlineJobPayload(t, 30), // 30s job timeout
		DeadlineAt:     &deadline,
		LeaseExpiresAt: time.Now().Add(1 * time.Hour),
	})
	elapsed := time.Since(start)

	if atomic.LoadInt32(&startCount) != 1 {
		t.Fatalf("expected runtime to start once, got %d", startCount)
	}
	// Runtime timeout must be expressed in whole seconds of deadline remaining.
	if capturedOpts.Timeout > 1 {
		t.Errorf("expected runtime timeout truncated to <=1s by deadline, got %ds", capturedOpts.Timeout)
	}
	if capturedOpts.Env["JOBPLANE_DEADLINE"] == "" {
		t.Error("expected JOBPLANE_DEADLINE to be propagated to the runtime environment")
	}
	if elapsed > 2*time.Second {
		t.Errorf("job must stop at the deadline, took %v", elapsed)
	}
	reason, errMsg, calls := capture.snapshot()
	if calls != 1 {
		t.Fatalf("expected exactly one result report, got %d", calls)
	}
	if reason != api.ResultReasonDeadline {
		t.Errorf("expected reason %q, got %q (msg: %s)", api.ResultReasonDeadline, reason, errMsg)
	}
}

// A job already past its deadline while queued must never start and must still
// produce a queryable expired outcome via reason=deadline.
func TestProcessItem_AlreadyExpiredNeverStarts(t *testing.T) {
	capture := &resultCapture{}
	var startCount int32

	rt := &MockRuntime{
		StartFunc: func(ctx context.Context, opts runtime.StartOptions) (runtime.Handle, error) {
			atomic.AddInt32(&startCount, 1)
			return &MockHandle{}, nil
		},
	}

	agent := newDeadlineTestAgent(t, rt, capture, "")
	execID := uuid.New()
	pastDeadline := time.Now().Add(-time.Second)

	agent.processItem(context.Background(), api.DequeuedExecution{
		ExecutionID:    execID,
		Payload:        deadlineJobPayload(t, 30),
		DeadlineAt:     &pastDeadline,
		LeaseExpiresAt: time.Now().Add(1 * time.Hour),
	})

	if atomic.LoadInt32(&startCount) != 0 {
		t.Fatal("expired execution must never be started by the worker")
	}
	reason, _, calls := capture.snapshot()
	if calls != 1 {
		t.Fatalf("expected one expiry report, got %d", calls)
	}
	if reason != api.ResultReasonDeadline {
		t.Errorf("expected reason %q, got %q", api.ResultReasonDeadline, reason)
	}
}

// A lease that has already expired at dequeue time must block the start to
// avoid a duplicate attempt, and report reason=lease_lost.
func TestProcessItem_LeaseExpiredBeforeStart(t *testing.T) {
	capture := &resultCapture{}
	var startCount int32

	rt := &MockRuntime{
		StartFunc: func(ctx context.Context, opts runtime.StartOptions) (runtime.Handle, error) {
			atomic.AddInt32(&startCount, 1)
			return &MockHandle{}, nil
		},
	}

	agent := newDeadlineTestAgent(t, rt, capture, "")
	execID := uuid.New()
	farDeadline := time.Now().Add(1 * time.Hour)
	staleLease := time.Now().Add(-time.Second)

	agent.processItem(context.Background(), api.DequeuedExecution{
		ExecutionID:    execID,
		Payload:        deadlineJobPayload(t, 30),
		DeadlineAt:     &farDeadline,
		LeaseExpiresAt: staleLease,
	})

	if atomic.LoadInt32(&startCount) != 0 {
		t.Fatal("execution with an expired lease must never start")
	}
	reason, _, calls := capture.snapshot()
	if calls != 1 {
		t.Fatalf("expected one result report, got %d", calls)
	}
	if reason != api.ResultReasonLeaseLost {
		t.Errorf("expected reason %q, got %q", api.ResultReasonLeaseLost, reason)
	}
}

// If heartbeats keep renewing the lease, the moving boundary must not kill a
// job that runs longer than the initial lease window.
func TestProcessItem_HeartbeatRenewsLease(t *testing.T) {
	capture := &resultCapture{}

	rt := &MockRuntime{
		StartFunc: func(ctx context.Context, opts runtime.StartOptions) (runtime.Handle, error) {
			return &MockHandle{
				WaitFunc: func(ctx context.Context) (runtime.ExitResult, error) {
					// Outlives the initial 300ms lease; survives only if the
					// heartbeat responses keep moving the boundary forward.
					select {
					case <-ctx.Done():
						return runtime.ExitResult{ExitCode: -1, Error: ctx.Err()}, ctx.Err()
					case <-time.After(700 * time.Millisecond):
						return runtime.ExitResult{ExitCode: 0}, nil
					}
				},
			}, nil
		},
	}

	// Every heartbeat returns a fresh far-future lease.
	renewedLease, _ := json.Marshal(api.HeartbeatResponse{
		LeaseExpiresAt: time.Now().Add(1 * time.Hour),
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/result"):
			var req api.ExecutionResultRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			capture.record(req)
			w.WriteHeader(http.StatusOK)
		case strings.Contains(r.URL.Path, "/heartbeat"):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(renewedLease)
		case strings.Contains(r.URL.Path, "/logs"):
			w.WriteHeader(http.StatusAccepted)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)

	agent := New(rt, AgentConfig{
		ControllerURL:     server.URL,
		HeartbeatInterval: 50 * time.Millisecond,
	}, nil)

	execID := uuid.New()
	farDeadline := time.Now().Add(1 * time.Hour)
	agent.processItem(context.Background(), api.DequeuedExecution{
		ExecutionID:    execID,
		Payload:        deadlineJobPayload(t, 30),
		DeadlineAt:     &farDeadline,
		LeaseExpiresAt: time.Now().Add(300 * time.Millisecond),
	})

	reason, _, calls := capture.snapshot()
	if calls != 1 {
		t.Fatalf("expected one result report, got %d", calls)
	}
	if reason != "" {
		t.Errorf("renewed lease should let the job succeed with no boundary reason, got %q", reason)
	}
}

// With no successful heartbeat, a short lease must fire mid-run and classify as
// lease_lost even though the job timeout and deadline are both far away.
func TestProcessItem_LeaseLostMidRun(t *testing.T) {
	capture := &resultCapture{}
	var stopCount int32

	rt := &MockRuntime{
		StartFunc: func(ctx context.Context, opts runtime.StartOptions) (runtime.Handle, error) {
			return &MockHandle{
				WaitFunc: func(ctx context.Context) (runtime.ExitResult, error) {
					<-ctx.Done()
					return runtime.ExitResult{ExitCode: -1, Error: ctx.Err()}, ctx.Err()
				},
				StopFunc: func(ctx context.Context) error {
					atomic.AddInt32(&stopCount, 1)
					return nil
				},
			}, nil
		},
	}

	// Empty heartbeat body: decode fails, so the guard never gets renewed.
	agent := newDeadlineTestAgent(t, rt, capture, "")
	execID := uuid.New()
	farDeadline := time.Now().Add(1 * time.Hour)

	start := time.Now()
	agent.processItem(context.Background(), api.DequeuedExecution{
		ExecutionID:    execID,
		Payload:        deadlineJobPayload(t, 30),
		DeadlineAt:     &farDeadline,
		LeaseExpiresAt: time.Now().Add(300 * time.Millisecond),
	})
	elapsed := time.Since(start)

	if elapsed > 2*time.Second {
		t.Errorf("lease loss should terminate quickly, took %v", elapsed)
	}
	reason, _, calls := capture.snapshot()
	if calls != 1 {
		t.Fatalf("expected one result report, got %d", calls)
	}
	if reason != api.ResultReasonLeaseLost {
		t.Errorf("expected reason %q, got %q", api.ResultReasonLeaseLost, reason)
	}
	if atomic.LoadInt32(&stopCount) != 1 {
		t.Error("expected the runtime handle to be stopped after lease loss")
	}
}

// A job whose own timeout fires before the deadline must keep reporting
// reason=timeout, proving the two boundaries stay distinguishable.
func TestProcessItem_JobTimeoutStillClassifiedAsTimeout(t *testing.T) {
	capture := &resultCapture{}

	rt := &MockRuntime{
		StartFunc: func(ctx context.Context, opts runtime.StartOptions) (runtime.Handle, error) {
			return &MockHandle{
				WaitFunc: func(ctx context.Context) (runtime.ExitResult, error) {
					<-ctx.Done()
					return runtime.ExitResult{ExitCode: -1, Error: ctx.Err()}, ctx.Err()
				},
			}, nil
		},
	}

	agent := newDeadlineTestAgent(t, rt, capture, "")
	execID := uuid.New()
	farDeadline := time.Now().Add(1 * time.Hour)

	agent.processItem(context.Background(), api.DequeuedExecution{
		ExecutionID:    execID,
		Payload:        deadlineJobPayload(t, 1), // 1s job timeout
		DeadlineAt:     &farDeadline,
		LeaseExpiresAt: time.Now().Add(1 * time.Hour),
	})

	reason, errMsg, calls := capture.snapshot()
	if calls != 1 {
		t.Fatalf("expected one result report, got %d", calls)
	}
	if reason != api.ResultReasonTimeout {
		t.Errorf("expected reason %q, got %q", api.ResultReasonTimeout, reason)
	}
	if !strings.Contains(errMsg, "timed out") {
		t.Errorf("expected timeout message, got %q", errMsg)
	}
}

func TestClassifyContextFailure(t *testing.T) {
	aliveLease := newLeaseGuard(time.Now().Add(time.Hour))
	lostLease := newLeaseGuard(time.Now().Add(-time.Second))
	lostLease.lostFlag = true // simulate the watcher having fired

	timeoutCtx, cancelTimeout := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancelTimeout()
	time.Sleep(10 * time.Millisecond) // force DeadlineExceeded

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	tests := []struct {
		name              string
		ctx               context.Context
		lease             *leaseGuard
		boundedByDeadline bool
		expected          failureReason
	}{
		{
			name:              "lease loss wins over every other signal",
			ctx:               timeoutCtx,
			lease:             lostLease,
			boundedByDeadline: true,
			expected:          reasonLeaseLost,
		},
		{
			name:              "deadline-exceeded with deadline source",
			ctx:               timeoutCtx,
			lease:             aliveLease,
			boundedByDeadline: true,
			expected:          reasonDeadline,
		},
		{
			name:              "deadline-exceeded with job-timeout source",
			ctx:               timeoutCtx,
			lease:             aliveLease,
			boundedByDeadline: false,
			expected:          reasonTimeout,
		},
		{
			name:              "plain cancellation carries no boundary reason",
			ctx:               canceledCtx,
			lease:             aliveLease,
			boundedByDeadline: false,
			expected:          reasonNone,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := classifyContextFailure(tt.ctx, tt.lease, tt.boundedByDeadline)
			if got != tt.expected {
				t.Errorf("expected %q, got %q", tt.expected, got)
			}
		})
	}
}

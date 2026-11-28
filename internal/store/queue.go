// Package store contains the database layer for jobplane.
package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Queue defines the interface for job queue operations.
// Implementations must use SELECT ... FOR UPDATE SKIP LOCKED semantics.
type Queue interface {
	// Enqueue adds a new execution to the queue.
	Enqueue(ctx context.Context, tx DBTransaction, executionID uuid.UUID, payload json.RawMessage, visibleAfter time.Time) (int64, error)

	// DequeueBatch claims up to 'limit' available executions atomically.
	// Returns nil slice if queue is empty.
	DequeueBatch(ctx context.Context, tenantIDs []uuid.UUID, limit int) ([]QueueItem, error)

	// Complete marks execution as SUCCEEDED/COMPLETED and saves the exit code.
	Complete(ctx context.Context, tx DBTransaction, executionID uuid.UUID, exitCode int, result json.RawMessage) error

	// Fail marks execution as FAILED.
	// If retries are exhausted, it saves the errMsg.
	Fail(ctx context.Context, tx DBTransaction, executionID uuid.UUID, exitCode *int, errMsg string) error

	// Expire marks an execution as EXPIRED because its absolute deadline was
	// reached. It is a terminal transition: the queue row is removed and the
	// execution is NOT moved to the DLQ and can never be retried.
	// Only non-terminal executions are affected, so a result that arrives late
	// can never overwrite a completed execution.
	Expire(ctx context.Context, tx DBTransaction, executionID uuid.UUID, errMsg string) error

	// SetVisibleAfter extends the visibility timeout (heartbeat).
	SetVisibleAfter(ctx context.Context, tx DBTransaction, executionID uuid.UUID, visibleAfter time.Time) error

	// GetLeaseExpiresAt returns the current visibility (lease) boundary of a
	// claimed execution so a heartbeat can report the effective lease time.
	GetLeaseExpiresAt(ctx context.Context, tx DBTransaction, executionID uuid.UUID) (time.Time, error)

	// Count tracks count of items in queue
	Count(ctx context.Context) (int64, error)

	// CountRunningExecutions returns the number of executions currently
	// running for a given tenant (status = RUNNING).
	CountRunningExecutions(ctx context.Context, tx DBTransaction, tenantID uuid.UUID) (int64, error)
}

// QueueItem represents a dequeued execution from the queue.
type QueueItem struct {
	ExecutionID uuid.UUID
	Payload     json.RawMessage
	// DeadlineAt is the absolute deadline copied from executions.
	// Nil means no absolute deadline applies.
	DeadlineAt *time.Time
	// LeaseExpiresAt is the point in time until which this claim (queue
	// visibility lease) is held. The worker must not keep running past it
	// without a successful heartbeat.
	LeaseExpiresAt time.Time
}

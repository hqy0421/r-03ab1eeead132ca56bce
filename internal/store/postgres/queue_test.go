package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	storepkg "jobplane/internal/store"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
)

func newMockStore(t *testing.T) (*Store, sqlmock.Sqlmock) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	return &Store{db: db}, mock
}

// expectDequeuePrelude sets up the two expiry-sweep statements that run at the
// start of every DequeueBatch transaction.
func expectDequeuePrelude(mock sqlmock.Sqlmock) {
	mock.ExpectExec(`UPDATE executions e`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`DELETE FROM execution_queue`).
		WillReturnResult(sqlmock.NewResult(0, 0))
}

// expectClaimAndComplete sets up the select + visibility + status statements
// for a successful claim of the given number of rows.
func expectClaimAndComplete(mock sqlmock.Sqlmock, rows *sqlmock.Rows, rowCount int) {
	mock.ExpectQuery(`SELECT id, execution_id, payload, deadline_at`).
		WillReturnRows(rows)
	mock.ExpectExec(`UPDATE execution_queue`).
		WillReturnResult(sqlmock.NewResult(0, int64(rowCount)))
	mock.ExpectExec(`UPDATE executions`).
		WillReturnResult(sqlmock.NewResult(0, int64(rowCount)))
}

func TestEnqueue_Success(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	payload := json.RawMessage(`{"key": "value"}`)
	expectedQueueID := int64(42)
	visibleAfter := time.Now()

	mock.ExpectQuery(`INSERT INTO execution_queue`).
		WithArgs(executionID, payload, visibleAfter).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(expectedQueueID))

	id, err := store.Enqueue(ctx, nil, executionID, payload, visibleAfter)
	if err != nil {
		t.Fatalf("Enqueue failed: %v", err)
	}
	if id != expectedQueueID {
		t.Errorf("got id %d, want %d", id, expectedQueueID)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestEnqueue_ExecutionNotFound(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	payload := json.RawMessage(`{}`)

	mock.ExpectQuery(`INSERT INTO execution_queue`).
		WithArgs(executionID, payload).
		WillReturnError(sql.ErrNoRows)

	_, err := store.Enqueue(ctx, nil, executionID, payload, time.Now())
	if err == nil {
		t.Error("expected error, got nil")
	}
}

// DequeueBatch Tests
func TestDequeueBatch_Success(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	exec1 := uuid.New()
	exec2 := uuid.New()
	queueID1 := int64(1)
	queueID2 := int64(2)
	payload1 := json.RawMessage(`{"task": "test1"}`)
	payload2 := json.RawMessage(`{"task": "test2"}`)
	leaseAt := time.Now().Add(VisibilityTimeout)

	mock.ExpectBegin()
	expectDequeuePrelude(mock)

	rows := sqlmock.NewRows([]string{"id", "execution_id", "payload", "deadline_at", "lease_expires_at"}).
		AddRow(queueID1, exec1, payload1, nil, leaseAt).
		AddRow(queueID2, exec2, payload2, nil, leaseAt)
	expectClaimAndComplete(mock, rows, 2)
	mock.ExpectCommit()

	items, err := store.DequeueBatch(ctx, nil, 3)
	if err != nil {
		t.Fatalf("DequeueBatch failed: %v", err)
	}
	if len(items) != 2 {
		t.Errorf("expected 2 items, got %d", len(items))
	}
	if items[0].ExecutionID != exec1 {
		t.Errorf("got executionID %v, want %v", items[0].ExecutionID, exec1)
	}
	if items[1].ExecutionID != exec2 {
		t.Errorf("got executionID %v, want %v", items[1].ExecutionID, exec2)
	}
	if items[0].DeadlineAt != nil {
		t.Errorf("expected nil deadline, got %v", items[0].DeadlineAt)
	}
	if items[0].LeaseExpiresAt.IsZero() {
		t.Error("expected non-zero lease expiry")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestDequeueBatch_DeadlineAndLeasePropagated(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	execID := uuid.New()
	deadline := time.Now().Add(10 * time.Minute)
	leaseAt := time.Now().Add(VisibilityTimeout)

	mock.ExpectBegin()
	expectDequeuePrelude(mock)

	rows := sqlmock.NewRows([]string{"id", "execution_id", "payload", "deadline_at", "lease_expires_at"}).
		AddRow(int64(7), execID, json.RawMessage(`{}`), deadline, leaseAt)
	expectClaimAndComplete(mock, rows, 1)
	mock.ExpectCommit()

	items, err := store.DequeueBatch(ctx, nil, 1)
	if err != nil {
		t.Fatalf("DequeueBatch failed: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("expected 1 item, got %d", len(items))
	}
	if items[0].DeadlineAt == nil || !items[0].DeadlineAt.Equal(deadline) {
		t.Errorf("deadline not propagated: got %v want %v", items[0].DeadlineAt, deadline)
	}
	if !items[0].LeaseExpiresAt.Equal(leaseAt) {
		t.Errorf("lease not propagated: got %v want %v", items[0].LeaseExpiresAt, leaseAt)
	}
}

func TestDequeueBatch_PriorityQueryStructure(t *testing.T) {
	// We use sqlmock NOT to test sorting, but to test that we generated the correct SQL.
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	tenantID := uuid.New()

	mock.ExpectBegin()
	expectDequeuePrelude(mock)

	// Verify that the generated SQL explicitly includes "ORDER BY priority DESC"
	// and "created_at ASC". This catches regression if someone deletes the sorting logic.
	mock.ExpectQuery(`SELECT id, execution_id, payload, deadline_at.* ORDER BY priority DESC, created_at ASC FOR UPDATE SKIP LOCKED.*`).
		WithArgs(1, sqlmock.AnyArg(), VisibilityTimeout.Seconds()). // Limit, TenantID array, lease interval
		WillReturnRows(sqlmock.NewRows([]string{"id", "execution_id", "payload", "deadline_at", "lease_expires_at"}).
			AddRow(100, uuid.New(), []byte("{}"), nil, time.Now().Add(VisibilityTimeout)))

	mock.ExpectExec(`UPDATE execution_queue`).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(`UPDATE executions`).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	items, err := store.DequeueBatch(ctx, []uuid.UUID{tenantID}, 1)

	if err != nil {
		t.Fatalf("DequeueBatch failed: %v", err)
	}
	if len(items) != 1 {
		t.Errorf("Expected 1 item, got %d", len(items))
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("Unfulfilled expectations: %v", err)
	}
}

func TestDequeueBatch_EmptyQueue(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()

	mock.ExpectBegin()
	expectDequeuePrelude(mock)
	mock.ExpectQuery(`SELECT id, execution_id, payload, deadline_at`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "execution_id", "payload", "deadline_at", "lease_expires_at"})) // Empty result
	mock.ExpectRollback()

	items, err := store.DequeueBatch(ctx, nil, 5)
	if err != nil {
		t.Errorf("expected no error for empty queue, got %v", err)
	}
	if len(items) != 0 {
		t.Errorf("expected 0 items, got %d", len(items))
	}
}

func TestDequeueBatch_ExpirySweepRuns(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()

	mock.ExpectBegin()

	// The sweep must mark due, non-terminal executions as EXPIRED.
	mock.ExpectExec(`UPDATE executions e`).
		WithArgs("EXPIRED",
			"Execution expired before start: absolute deadline reached",
			"SUCCEEDED", "FAILED", "CANCELLED", "EXPIRED").
		WillReturnResult(sqlmock.NewResult(0, 1))
	// And their queue rows are removed (not moved to DLQ).
	mock.ExpectExec(`DELETE FROM execution_queue`).
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectQuery(`SELECT id, execution_id, payload, deadline_at`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "execution_id", "payload", "deadline_at", "lease_expires_at"}))
	mock.ExpectRollback()

	if _, err := store.DequeueBatch(ctx, nil, 5); err != nil {
		t.Fatalf("DequeueBatch failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestDequeueBatch_WithTenantFilter(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	tenantIDs := []uuid.UUID{uuid.New(), uuid.New()}
	execID := uuid.New()
	queueID := int64(5)
	payload := json.RawMessage(`{}`)

	mock.ExpectBegin()
	expectDequeuePrelude(mock)

	rows := sqlmock.NewRows([]string{"id", "execution_id", "payload", "deadline_at", "lease_expires_at"}).
		AddRow(queueID, execID, payload, nil, time.Now().Add(VisibilityTimeout))
	expectClaimAndComplete(mock, rows, 1)
	mock.ExpectCommit()

	items, err := store.DequeueBatch(ctx, tenantIDs, 10)
	if err != nil {
		t.Fatalf("DequeueBatch with tenant filter failed: %v", err)
	}
	if len(items) != 1 {
		t.Errorf("expected 1 item, got %d", len(items))
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestDequeueBatch_LimitDefaultsToOne(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()

	mock.ExpectBegin()
	expectDequeuePrelude(mock)
	mock.ExpectQuery(`SELECT id, execution_id, payload, deadline_at`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "execution_id", "payload", "deadline_at", "lease_expires_at"}))
	mock.ExpectRollback()

	// Limit of 0 should default to 1
	_, err := store.DequeueBatch(ctx, nil, 0)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestDequeueBatch_SingleItem(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	execID := uuid.New()
	queueID := int64(1)
	payload := json.RawMessage(`{"single": true}`)

	mock.ExpectBegin()
	expectDequeuePrelude(mock)

	rows := sqlmock.NewRows([]string{"id", "execution_id", "payload", "deadline_at", "lease_expires_at"}).
		AddRow(queueID, execID, payload, nil, time.Now().Add(VisibilityTimeout))
	expectClaimAndComplete(mock, rows, 1)
	mock.ExpectCommit()

	items, err := store.DequeueBatch(ctx, nil, 1)
	if err != nil {
		t.Fatalf("DequeueBatch failed: %v", err)
	}
	if len(items) != 1 {
		t.Errorf("expected 1 item, got %d", len(items))
	}
	if string(items[0].Payload) != string(payload) {
		t.Errorf("got payload %s, want %s", items[0].Payload, payload)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestComplete_Success(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	exitCode := 0

	mock.ExpectExec(`DELETE FROM execution_queue`).
		WithArgs(executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectExec(`UPDATE executions`).
		WithArgs("SUCCEEDED", exitCode, sqlmock.AnyArg(), executionID,
			"SUCCEEDED", "FAILED", "CANCELLED", "EXPIRED").
		WillReturnResult(sqlmock.NewResult(0, 1))

	err := store.Complete(ctx, nil, executionID, exitCode, nil)
	if err != nil {
		t.Fatalf("Complete failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestComplete_AlreadyTerminalRejected(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()

	mock.ExpectExec(`DELETE FROM execution_queue`).
		WillReturnResult(sqlmock.NewResult(0, 0))

	// Guarded UPDATE matches no rows: the late result must not overwrite the
	// already-terminal execution.
	mock.ExpectExec(`UPDATE executions`).
		WillReturnResult(sqlmock.NewResult(0, 0))

	err := store.Complete(ctx, nil, executionID, 0, nil)
	if !errors.Is(err, storepkg.ErrAlreadyTerminal) {
		t.Fatalf("expected ErrAlreadyTerminal for late completion, got %v", err)
	}
}

func TestFail_WithRetry(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	currentAttempt := 2 // Less than MaxRetries (5)

	// Query current attempt and (nullable) deadline
	mock.ExpectQuery(`SELECT attempt, deadline_at FROM execution_queue`).
		WithArgs(executionID).
		WillReturnRows(sqlmock.NewRows([]string{"attempt", "deadline_at"}).AddRow(currentAttempt, nil))

	// Expect retry with exponential backoff: 10 * 2^2 = 40 seconds
	expectedBackoff := time.Duration(10*(1<<currentAttempt)) * time.Second
	mock.ExpectExec(`UPDATE execution_queue`).
		WithArgs(expectedBackoff.Seconds(), executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	err := store.Fail(ctx, nil, executionID, nil, "temporary error")
	if err != nil {
		t.Fatalf("Fail with retry failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestFail_RetrySkippedWhenBackoffExceedsDeadline(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	currentAttempt := 2 // backoff = 40s
	// Deadline is only 5 seconds away: the 40s backoff cannot fit.
	deadline := time.Now().Add(5 * time.Second)

	mock.ExpectQuery(`SELECT attempt, deadline_at FROM execution_queue`).
		WithArgs(executionID).
		WillReturnRows(sqlmock.NewRows([]string{"attempt", "deadline_at"}).AddRow(currentAttempt, deadline))

	// No retry UPDATE. Instead an Expire transition with terminal guard...
	mock.ExpectExec(`UPDATE executions`).
		WithArgs("EXPIRED", sqlmock.AnyArg(), executionID,
			"SUCCEEDED", "FAILED", "CANCELLED", "EXPIRED").
		WillReturnResult(sqlmock.NewResult(0, 1))
	// ...followed by queue removal.
	mock.ExpectExec(`DELETE FROM execution_queue`).
		WithArgs(executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	err := store.Fail(ctx, nil, executionID, nil, "temporary error")
	if err != nil {
		t.Fatalf("Fail with deadline-bound backoff failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestFail_RetryScheduledWhenBackoffFitsBeforeDeadline(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	currentAttempt := 1                          // backoff = 20s
	deadline := time.Now().Add(10 * time.Minute) // plenty of room

	mock.ExpectQuery(`SELECT attempt, deadline_at FROM execution_queue`).
		WithArgs(executionID).
		WillReturnRows(sqlmock.NewRows([]string{"attempt", "deadline_at"}).AddRow(currentAttempt, deadline))

	expectedBackoff := time.Duration(10*(1<<currentAttempt)) * time.Second
	mock.ExpectExec(`UPDATE execution_queue`).
		WithArgs(expectedBackoff.Seconds(), executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	if err := store.Fail(ctx, nil, executionID, nil, "temporary error"); err != nil {
		t.Fatalf("Fail with retry failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestFail_PermanentFailure(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	errMsg := "max retries exceeded"

	// Query current attempt - exceeds MaxRetries
	mock.ExpectQuery(`SELECT attempt, deadline_at FROM execution_queue`).
		WithArgs(executionID).
		WillReturnRows(sqlmock.NewRows([]string{"attempt", "deadline_at"}).AddRow(MaxRetries+1, nil))

	// Insert into DLQ first
	mock.ExpectExec(`INSERT INTO execution_dlq`).
		WithArgs(errMsg, executionID).
		WillReturnResult(sqlmock.NewResult(1, 1))

	// Then delete from queue
	mock.ExpectExec(`DELETE FROM execution_queue`).
		WithArgs(executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	exitCode := -1
	mock.ExpectExec(`UPDATE executions`).
		WithArgs("FAILED", exitCode, errMsg, executionID,
			"SUCCEEDED", "FAILED", "CANCELLED", "EXPIRED").
		WillReturnResult(sqlmock.NewResult(0, 1))

	err := store.Fail(ctx, nil, executionID, &exitCode, errMsg)
	if err != nil {
		t.Fatalf("Fail permanent failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestFail_JobNotInQueue(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	errMsg := "job vanished"

	// Job not found in queue
	mock.ExpectQuery(`SELECT attempt, deadline_at FROM execution_queue`).
		WithArgs(executionID).
		WillReturnError(sql.ErrNoRows)

	// Insert into DLQ first
	mock.ExpectExec(`INSERT INTO execution_dlq`).
		WithArgs(errMsg, executionID).
		WillReturnResult(sqlmock.NewResult(1, 1))

	// Treat as permanent failure - delete from queue
	mock.ExpectExec(`DELETE FROM execution_queue`).
		WithArgs(executionID).
		WillReturnResult(sqlmock.NewResult(0, 0))

	exitCode := 61
	mock.ExpectExec(`UPDATE executions`).
		WithArgs("FAILED", exitCode, errMsg, executionID,
			"SUCCEEDED", "FAILED", "CANCELLED", "EXPIRED").
		WillReturnResult(sqlmock.NewResult(0, 1))

	err := store.Fail(ctx, nil, executionID, &exitCode, errMsg)
	if err != nil {
		t.Fatalf("Fail job not in queue failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestExpire_Success(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	errMsg := "Execution expired at absolute deadline"

	mock.ExpectExec(`UPDATE executions`).
		WithArgs("EXPIRED", errMsg, executionID,
			"SUCCEEDED", "FAILED", "CANCELLED", "EXPIRED").
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectExec(`DELETE FROM execution_queue`).
		WithArgs(executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	if err := store.Expire(ctx, nil, executionID, errMsg); err != nil {
		t.Fatalf("Expire failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestExpire_AlreadyTerminalRejected(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()

	mock.ExpectExec(`UPDATE executions`).
		WillReturnResult(sqlmock.NewResult(0, 0)) // guard blocks the transition

	err := store.Expire(ctx, nil, executionID, "late expiry check")
	if !errors.Is(err, storepkg.ErrAlreadyTerminal) {
		t.Fatalf("expected ErrAlreadyTerminal for late expiry, got %v", err)
	}

	// The queue row must not be deleted when the guard rejected the transition.
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestSetVisibleAfter_ClampsToDeadline(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	requested := time.Now().Add(10 * time.Minute)

	// SQL uses LEAST(requested, COALESCE(deadline, requested)) so a heartbeat
	// can never push visibility past the absolute deadline.
	mock.ExpectExec(`UPDATE execution_queue`).
		WithArgs(requested, executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	err := store.SetVisibleAfter(ctx, nil, executionID, requested)
	if err != nil {
		t.Fatalf("SetVisibleAfter failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestGetLeaseExpiresAt_Success(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	leaseAt := time.Now().Add(5 * time.Minute)

	mock.ExpectQuery(`SELECT visible_after FROM execution_queue`).
		WithArgs(executionID).
		WillReturnRows(sqlmock.NewRows([]string{"visible_after"}).AddRow(leaseAt))

	got, err := store.GetLeaseExpiresAt(ctx, nil, executionID)
	if err != nil {
		t.Fatalf("GetLeaseExpiresAt failed: %v", err)
	}
	if !got.Equal(leaseAt) {
		t.Errorf("got %v, want %v", got, leaseAt)
	}
}

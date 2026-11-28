package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"jobplane/internal/store"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

// Default retry policy
const (
	MaxRetries        = 5
	VisibilityTimeout = 5 * time.Minute
)

// terminalStatuses are execution states from which no transition is allowed.
// Every terminal write must guard against overwriting one of these, so a
// result that arrives late (at-least-once delivery) can never change the
// already-recorded outcome.
var terminalStatuses = []string{
	string(store.ExecutionStatusCompleted),
	string(store.ExecutionStatusFailed),
	string(store.ExecutionStatusCancelled),
	string(store.ExecutionStatusExpired),
}

// Enqueue adds a job to the execution_queue.
// The absolute deadline is copied from the executions row inside the same
// statement so the queue table alone can drive dequeue and expiry decisions.
func (s *Store) Enqueue(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, payload json.RawMessage, visibleAfter time.Time) (int64, error) {
	if visibleAfter.IsZero() {
		visibleAfter = time.Now()
	}

	query := `
		INSERT INTO execution_queue (execution_id, tenant_id, payload, priority, visible_after, deadline_at)
		SELECT $1, tenant_id, $2, priority, $3, deadline_at
		FROM executions
		WHERE id = $1
		RETURNING id
	`

	var executor store.DBTransaction = s.db
	if tx != nil {
		executor = tx
	}

	var id int64
	err := executor.QueryRowContext(ctx, query, executionID, payload, visibleAfter).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("failed to enqueue execution %s: %w", executionID, err)
	}

	return id, nil
}

// DequeueBatch claims up to 'limit' available executions atomically using SELECT ... FOR UPDATE SKIP LOCKED.
// Within the same transaction it first sweeps executions whose absolute
// deadline has already passed: those become EXPIRED and are never started.
// Returns nil slice if queue is empty.
func (s *Store) DequeueBatch(ctx context.Context, tenantIDs []uuid.UUID, limit int) ([]store.QueueItem, error) {
	if limit <= 0 {
		limit = 1
	}

	// Start a transaction for the batch dequeue operation
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// 1. Expire due queue items that are not currently running. Running items
	//    are owned by a worker and bounded by its deadline-aware context; they
	//    are terminated and reported by the worker, not swept out from under it.
	expireQuery := `
		UPDATE executions e
		SET status = $1,
		    error_message = COALESCE(e.error_message, $2),
		    finished_at = NOW()
		FROM execution_queue q
		WHERE q.execution_id = e.id
		  AND q.deadline_at IS NOT NULL
		  AND q.deadline_at <= NOW()
		  AND e.status NOT IN (` + placeholders(3, len(terminalStatuses)) + `)
	`
	expireArgs := []any{store.ExecutionStatusExpired, "Execution expired before start: absolute deadline reached"}
	for _, st := range terminalStatuses {
		expireArgs = append(expireArgs, st)
	}
	if _, err := tx.ExecContext(ctx, expireQuery, expireArgs...); err != nil {
		return nil, fmt.Errorf("deadline expiry sweep failed: %w", err)
	}

	// Remove the expired rows from the queue. They are deliberately NOT moved
	// to the DLQ: expiry is a distinct terminal outcome, not a retryable failure.
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM execution_queue
		WHERE deadline_at IS NOT NULL AND deadline_at <= NOW()
	`); err != nil {
		return nil, fmt.Errorf("failed to remove expired queue items: %w", err)
	}

	// 2. Build WHERE clause and args for claimable work
	args := []interface{}{limit}
	whereClause := "WHERE visible_after <= NOW()"
	tenantArgPos := -1

	if len(tenantIDs) > 0 {
		whereClause += " AND tenant_id = ANY($2)"
		args = append(args, pq.Array(tenantIDs))
		tenantArgPos = 2
	}

	// The lease granted by the claim is VisibilityTimeout from claim time.
	leaseArgPos := 2
	if tenantArgPos == 2 {
		leaseArgPos = 3
	}

	selectQuery := fmt.Sprintf(`
		SELECT id, execution_id, payload, deadline_at, (NOW() + ($%d * INTERVAL '1 second'))
		FROM execution_queue
		%s
		ORDER BY priority DESC, created_at ASC
		FOR UPDATE SKIP LOCKED
		LIMIT $1
	`, leaseArgPos, whereClause)

	selectArgs := make([]interface{}, 0, len(args)+1)
	selectArgs = append(selectArgs, args[0])
	if tenantArgPos == 2 {
		selectArgs = append(selectArgs, args[1], VisibilityTimeout.Seconds())
	} else {
		selectArgs = append(selectArgs, VisibilityTimeout.Seconds())
	}

	rows, err := tx.QueryContext(ctx, selectQuery, selectArgs...)
	if err != nil {
		return nil, fmt.Errorf("batch dequeue query failed: %w", err)
	}
	defer rows.Close()

	var items []store.QueueItem
	var queueIDs []int64

	for rows.Next() {
		var queueID int64
		var item store.QueueItem
		if err := rows.Scan(&queueID, &item.ExecutionID, &item.Payload, &item.DeadlineAt, &item.LeaseExpiresAt); err != nil {
			return nil, fmt.Errorf("batch dequeue scan failed: %w", err)
		}
		items = append(items, item)
		queueIDs = append(queueIDs, queueID)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch dequeue rows error: %w", err)
	}

	// Empty queue
	if len(items) == 0 {
		return nil, nil
	}

	// 3. Bulk update visibility timeout for all claimed jobs
	_, err = tx.ExecContext(ctx, `
		UPDATE execution_queue
		SET attempt = attempt + 1, visible_after = NOW() + ($1 * INTERVAL '1 second')
		WHERE id = ANY($2)
	`, VisibilityTimeout.Seconds(), pq.Array(queueIDs))
	if err != nil {
		return nil, fmt.Errorf("batch visibility update failed: %w", err)
	}

	_, err = tx.ExecContext(ctx, `
		UPDATE executions e
		SET
			status = $1,
			started_at = COALESCE(e.started_at, NOW()),
			attempt = eq.attempt
		FROM execution_queue eq
		WHERE eq.id = ANY($2)
		  AND e.id = eq.execution_id
	`, store.ExecutionStatusRunning, pq.Array(queueIDs))
	if err != nil {
		return nil, fmt.Errorf("batch status update failed: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return items, nil
}

// placeholders returns "$start, $start+1, ... $start+count-1" for building IN clauses.
func placeholders(start, count int) string {
	out := ""
	for i := 0; i < count; i++ {
		if i > 0 {
			out += ", "
		}
		out += fmt.Sprintf("$%d", start+i)
	}
	return out
}

// Complete handles a successful job execution.
// The terminal-state guard ensures a late result cannot overwrite an
// execution that already reached a terminal state (e.g. expired elsewhere).
func (s *Store) Complete(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, exitCode int, result json.RawMessage) error {
	executor := s.getExecutor(tx)

	// Delete from Queue
	_, err := executor.ExecContext(ctx, "DELETE FROM execution_queue WHERE execution_id = $1", executionID)
	if err != nil {
		return err
	}

	// Update History, but only if the execution is not already terminal.
	res, err := executor.ExecContext(ctx, `
		UPDATE executions
		SET status = $1, exit_code = $2, result = $3, finished_at = NOW()
		WHERE id = $4 AND status NOT IN (`+placeholders(5, len(terminalStatuses))+`)
	`, appendTerminalArgs(store.ExecutionStatusCompleted, exitCode, result, executionID)...)
	if err != nil {
		return err
	}

	return assertRowAffected(res, executionID, "complete")
}

// Fail handles a failed job execution with retries.
// A retry is only scheduled when the exponential backoff would make the item
// visible again before its absolute deadline; otherwise the execution becomes
// terminal immediately (FAILED, or EXPIRED when the deadline is the boundary).
func (s *Store) Fail(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, exitCode *int, errMsg string) error {
	executor := s.getExecutor(tx)

	// Check current attempts and absolute deadline
	var attempt int
	var deadline sql.NullTime
	err := executor.QueryRowContext(ctx,
		"SELECT attempt, deadline_at FROM execution_queue WHERE execution_id = $1",
		executionID,
	).Scan(&attempt, &deadline)

	isFatal := false
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			// Job not found in queue -> treat as fatal/already gone
			isFatal = true
		} else {
			// Return actual DB error to avoid accidentally retrying
			return err
		}
	} else if attempt > MaxRetries {
		isFatal = true
	}

	if !isFatal {
		// RETRY: Exponential Backoff (10s * 2^attempt)
		backoff := time.Duration(10*(1<<attempt)) * time.Second

		// If the item would only become visible again at or after its
		// deadline, scheduling another attempt is pointless.
		if deadline.Valid {
			visibleAgainAt := time.Now().Add(backoff)
			if !visibleAgainAt.Before(deadline.Time) {
				return s.Expire(ctx, tx, executionID, fmt.Sprintf(
					"Execution expired: retry backoff (%s) would exceed absolute deadline %s",
					backoff, deadline.Time.UTC().Format(time.RFC3339),
				))
			}
		}

		_, err = executor.ExecContext(ctx, `
			UPDATE execution_queue
			SET visible_after = NOW() + ($1 * INTERVAL '1 second')
			WHERE execution_id = $2
		`, backoff.Seconds(), executionID)
		return err
	}

	// move the execution to DLQ
	_, err = executor.ExecContext(ctx,
		`INSERT INTO execution_dlq (execution_id, tenant_id, payload, error_message, attempts, failed_at)
			SELECT execution_id, tenant_id, payload, $1, attempt, NOW()
			FROM execution_queue WHERE execution_id = $2`,
		errMsg, executionID,
	)
	if err != nil {
		return fmt.Errorf("failed to move failed job to DLQ: %w", err)
	}

	// permanent failure
	_, err = executor.ExecContext(ctx, "DELETE FROM execution_queue WHERE execution_id = $1", executionID)
	if err != nil {
		return fmt.Errorf("failed to delete failed job from queue: %w", err)
	}

	res, err := executor.ExecContext(ctx, `
		UPDATE executions
		SET status = $1, exit_code = $2, error_message = $3, finished_at = NOW()
		WHERE id = $4 AND status NOT IN (`+placeholders(5, len(terminalStatuses))+`)
	`, appendTerminalArgs(store.ExecutionStatusFailed, exitCode, errMsg, executionID)...)
	if err != nil {
		return err
	}

	return assertRowAffected(res, executionID, "fail")
}

// Expire marks an execution as EXPIRED and removes it from the queue without
// going through the DLQ. Only non-terminal executions can be expired, so a
// late expiry check can never re-label a completed execution.
func (s *Store) Expire(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, errMsg string) error {
	executor := s.getExecutor(tx)

	res, err := executor.ExecContext(ctx, `
		UPDATE executions
		SET status = $1, error_message = $2, finished_at = NOW()
		WHERE id = $3 AND status NOT IN (`+placeholders(4, len(terminalStatuses))+`)
	`, appendTerminalArgs(store.ExecutionStatusExpired, errMsg, executionID)...)
	if err != nil {
		return fmt.Errorf("failed to mark execution %s expired: %w", executionID, err)
	}
	if err := assertRowAffected(res, executionID, "expire"); err != nil {
		return err
	}

	if _, err := executor.ExecContext(ctx,
		"DELETE FROM execution_queue WHERE execution_id = $1", executionID); err != nil {
		return fmt.Errorf("failed to delete expired job from queue: %w", err)
	}
	return nil
}

// SetVisibleAfter extends the heartbeat.
// A heartbeat can never extend visibility past the absolute deadline.
func (s *Store) SetVisibleAfter(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, visibleAfter time.Time) error {
	executor := s.getExecutor(tx)
	_, err := executor.ExecContext(ctx, `
		UPDATE execution_queue
		SET visible_after = LEAST($1, COALESCE(deadline_at, $1))
		WHERE execution_id = $2
	`, visibleAfter, executionID)
	return err
}

// GetLeaseExpiresAt returns the current visibility boundary of a claimed
// execution, i.e. when its lease expires.
func (s *Store) GetLeaseExpiresAt(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID) (time.Time, error) {
	executor := s.getExecutor(tx)
	var leaseExpiresAt time.Time
	err := executor.QueryRowContext(ctx,
		"SELECT visible_after FROM execution_queue WHERE execution_id = $1",
		executionID,
	).Scan(&leaseExpiresAt)
	if err != nil {
		return time.Time{}, err
	}
	return leaseExpiresAt, nil
}

func (s *Store) Count(ctx context.Context) (int64, error) {
	var count int64
	// Count everything in the queue, including invisible (scheduled/backoff) jobs
	// to see the true backlog size.
	query := "SELECT COUNT(*) FROM execution_queue"
	err := s.db.QueryRowContext(ctx, query).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to count queue: %w", err)
	}
	return count, nil
}

func (s *Store) getExecutor(tx store.DBTransaction) store.DBTransaction {
	if tx != nil {
		return tx
	}
	return s.db
}

// appendTerminalArgs builds the positional args for a guarded terminal UPDATE.
// leading are the statement-specific args (status first); the guarded status
// list is appended at the end matching placeholders(start, ...).
func appendTerminalArgs(leading ...any) []any {
	args := make([]any, 0, len(leading)+len(terminalStatuses))
	args = append(args, leading...)
	for _, st := range terminalStatuses {
		args = append(args, st)
	}
	return args
}

// assertRowAffected turns a no-op guarded UPDATE into the sentinel
// store.ErrAlreadyTerminal. It means the execution had already reached a
// terminal state and the late transition was correctly rejected; callers use
// errors.Is to distinguish this benign duplicate from a real database failure.
func assertRowAffected(res sql.Result, executionID uuid.UUID, action string) error {
	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return fmt.Errorf("cannot %s execution %s: %w", action, executionID, store.ErrAlreadyTerminal)
	}
	return nil
}

DROP INDEX IF EXISTS idx_queue_deadline;

ALTER TABLE execution_queue DROP COLUMN IF EXISTS deadline_at;

ALTER TABLE executions DROP CONSTRAINT IF EXISTS executions_status_check;
ALTER TABLE executions ADD CONSTRAINT executions_status_check
    CHECK (status IN ('PENDING', 'SCHEDULED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED'));

ALTER TABLE executions DROP COLUMN IF EXISTS deadline_at;

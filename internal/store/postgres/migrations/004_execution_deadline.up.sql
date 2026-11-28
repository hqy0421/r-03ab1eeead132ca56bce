-- Absolute execution deadline support.
-- A deadline is an absolute point in time after which the execution has lost
-- its value: it must never be (re)started and any in-flight attempt is bounded
-- by it. NULL means no absolute deadline (only job timeout/lease apply).

-- 1. Executions: deadline column + new terminal status EXPIRED
ALTER TABLE executions ADD COLUMN deadline_at TIMESTAMP;

ALTER TABLE executions DROP CONSTRAINT IF EXISTS executions_status_check;
ALTER TABLE executions ADD CONSTRAINT executions_status_check
    CHECK (status IN ('PENDING', 'SCHEDULED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'CANCELLED', 'EXPIRED'));

-- 2. Queue: denormalized deadline so dequeue/expiry can be decided without a
--    join. It is copied from executions at enqueue time and never changes.
ALTER TABLE execution_queue ADD COLUMN deadline_at TIMESTAMP;

-- Supports the lazy expiry sweep inside the dequeue transaction
-- (WHERE deadline_at IS NOT NULL AND deadline_at <= NOW()).
CREATE INDEX idx_queue_deadline ON execution_queue (deadline_at)
WHERE deadline_at IS NOT NULL;

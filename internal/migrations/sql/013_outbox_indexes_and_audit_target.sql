-- 013_outbox_indexes_and_audit_target.sql:
-- 1. Replace idx_sys_outbox_status_updated with narrow partial indexes for stale processing
--    recovery and delivered row cleanup by sink_id.
-- 2. Widen sys_audit_logs.target_id to TEXT so batch/long audit target IDs never truncate or fail.

DROP INDEX IF EXISTS idx_sys_outbox_status_updated;

CREATE INDEX IF NOT EXISTS idx_sys_outbox_processing_updated
    ON sys_outbox (updated_at)
    WHERE status = 'processing';

CREATE INDEX IF NOT EXISTS idx_sys_outbox_delivered_sink
    ON sys_outbox (sink_id)
    WHERE status = 'delivered';

ALTER TABLE sys_audit_logs
    ALTER COLUMN target_id TYPE TEXT;

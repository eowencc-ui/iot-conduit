-- 011_outbox_device_and_index_cleanup.sql:
-- 1. Add composite index for per-device outbox lookups/pagination.
-- 2. Drop superseded redundant sys_outbox indexes to reduce write amplification.
-- 3. Replace idx_sys_outbox_active_backlog with (sink_id, status) for O(1) active backlog & status checks.

CREATE INDEX IF NOT EXISTS idx_sys_outbox_device_id
    ON sys_outbox (device_id, id DESC);

DROP INDEX IF EXISTS idx_sys_outbox_dispatch;
DROP INDEX IF EXISTS idx_sys_outbox_expire;
DROP INDEX IF EXISTS idx_sys_outbox_expire_active;
DROP INDEX IF EXISTS idx_sys_outbox_claim_ready;
DROP INDEX IF EXISTS idx_sys_outbox_active_backlog;

CREATE INDEX IF NOT EXISTS idx_sys_outbox_active_backlog
    ON sys_outbox (sink_id, status)
    WHERE status IN ('pending', 'processing', 'retrying');

-- 008_outbox_claim_partial_indexes.sql:
-- 1. Partial composite index matching OutboxDispatcher.processOnce() claim query
--    (WHERE sink_id = $1 AND status IN ('pending', 'retrying') ORDER BY id ASC LIMIT $2)
--    so batch claiming stays O(batch_size) instead of scanning/sorting hundreds of thousands
--    of delivered or queued rows during sustained multi-minute outbox load.
-- 2. Partial index on active created_at so GetOldestActiveOutboxAgeSec() computes MIN(created_at)
--    in O(1) via B-tree leftmost lookup without scanning active rows.
-- 3. Tune autovacuum on high-churn sys_outbox so dead tuples from pending->processing->delivered
--    transitions are reclaimed promptly without index bloat.

CREATE INDEX IF NOT EXISTS idx_sys_outbox_claim_ready
    ON sys_outbox (sink_id, id ASC)
    WHERE status IN ('pending', 'retrying');

CREATE INDEX IF NOT EXISTS idx_sys_outbox_active_created
    ON sys_outbox (created_at ASC)
    WHERE status IN ('pending', 'processing', 'retrying');

ALTER TABLE sys_outbox SET (
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_analyze_scale_factor = 0.01
);

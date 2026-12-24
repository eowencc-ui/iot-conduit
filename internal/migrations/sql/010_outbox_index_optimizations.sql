-- 010_outbox_index_optimizations.sql: Align partial indexes with scheduled claim & global TTL expiry queries

CREATE INDEX IF NOT EXISTS idx_sys_outbox_claim_sched
    ON sys_outbox (sink_id, next_retry_at ASC, id ASC)
    WHERE status IN ('pending', 'retrying');

CREATE INDEX IF NOT EXISTS idx_sys_outbox_expire_global
    ON sys_outbox (expire_at ASC, id ASC)
    WHERE status IN ('pending', 'retrying');

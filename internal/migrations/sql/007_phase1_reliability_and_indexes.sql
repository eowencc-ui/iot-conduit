-- 007_phase1_reliability_and_indexes.sql:
-- 1. Add sys_sinks.lifecycle_status ('active' | 'draining' | 'archived') for orphan sink protection
-- 2. Replace CASCADE FK on sys_outbox(sink_id) with ON DELETE RESTRICT to protect buffered/failed rows
-- 3. Add partial indexes for dead_letter queries, active TTL expiry, and delivered cleanup

ALTER TABLE sys_sinks
    ADD COLUMN IF NOT EXISTS lifecycle_status VARCHAR(24) NOT NULL DEFAULT 'active';

DO $$
DECLARE
    fk_name TEXT;
BEGIN
    SELECT c.conname INTO fk_name
    FROM pg_constraint c
    JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY(c.conkey)
    WHERE c.conrelid = 'sys_outbox'::regclass
      AND c.contype = 'f'
      AND c.confrelid = 'sys_sinks'::regclass
      AND a.attname = 'sink_id'
    LIMIT 1;

    IF fk_name IS NOT NULL THEN
        EXECUTE format('ALTER TABLE sys_outbox DROP CONSTRAINT %I', fk_name);
    END IF;

    ALTER TABLE sys_outbox
        ADD CONSTRAINT fk_sys_outbox_sink_restrict
        FOREIGN KEY (sink_id) REFERENCES sys_sinks(id) ON DELETE RESTRICT;
END
$$;

CREATE INDEX IF NOT EXISTS idx_sys_outbox_dead_letter
    ON sys_outbox (sink_id, id DESC)
    WHERE status = 'dead_letter';

CREATE INDEX IF NOT EXISTS idx_sys_outbox_expire_active
    ON sys_outbox (sink_id, expire_at)
    WHERE status IN ('pending', 'retrying');

CREATE INDEX IF NOT EXISTS idx_sys_outbox_delivered_cleanup
    ON sys_outbox (updated_at, id)
    WHERE status = 'delivered';

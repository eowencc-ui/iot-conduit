-- 004_device_shadow_and_decoupled.sql: Persistent Reported Device Shadow & Outbox delivered-cleanup index

ALTER TABLE sys_devices
    ADD COLUMN IF NOT EXISTS shadow_reported JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS shadow_updated_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_sys_outbox_status_updated
    ON sys_outbox (status, updated_at);

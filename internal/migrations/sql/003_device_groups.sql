-- 003_device_groups.sql: Device grouping & group-scoped routing support

CREATE TABLE IF NOT EXISTS sys_device_groups (
    id          VARCHAR(64) PRIMARY KEY,
    name        VARCHAR(128) NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE sys_devices
    ADD COLUMN IF NOT EXISTS group_id VARCHAR(64) REFERENCES sys_device_groups(id) ON DELETE SET NULL;

CREATE INDEX IF NOT EXISTS idx_sys_devices_group ON sys_devices (group_id);

ALTER TABLE sys_routes
    ADD COLUMN IF NOT EXISTS group_id VARCHAR(64) NOT NULL DEFAULT '';

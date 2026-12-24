-- 009_runtime_meta_and_fixes.sql:
-- Persisted runtime metadata key-value store (e.g., admin_session_epoch across restarts and replicas).

CREATE TABLE IF NOT EXISTS sys_runtime_meta (
    key        VARCHAR(64) PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO sys_runtime_meta (key, value)
VALUES ('admin_session_epoch', '1')
ON CONFLICT (key) DO NOTHING;

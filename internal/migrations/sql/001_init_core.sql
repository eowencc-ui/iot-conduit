-- 001_init_core.sql: Core metadata, transactional outbox, and security tables

CREATE TABLE IF NOT EXISTS sys_schema_migrations (
    version    VARCHAR(64) PRIMARY KEY,
    name       VARCHAR(255) NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS sys_products (
    id               VARCHAR(64) PRIMARY KEY,
    name             VARCHAR(128) NOT NULL,
    default_codec    VARCHAR(64) NOT NULL DEFAULT 'mqtt_std',
    table_name       VARCHAR(64) NOT NULL UNIQUE,
    view_name        VARCHAR(64) NOT NULL UNIQUE,
    fixed_columns    JSONB NOT NULL DEFAULT '[]'::jsonb,
    candidate_fields JSONB NOT NULL DEFAULT '[]'::jsonb,
    unit_dict        JSONB NOT NULL DEFAULT '{}'::jsonb,
    description      TEXT NOT NULL DEFAULT '',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS sys_devices (
    id                     VARCHAR(64) PRIMARY KEY,
    product_id             VARCHAR(64) NOT NULL REFERENCES sys_products(id) ON DELETE RESTRICT,
    name                   VARCHAR(128) NOT NULL DEFAULT '',
    protocol               VARCHAR(64) NOT NULL DEFAULT 'mqtt_std',
    secret_enc             TEXT NOT NULL DEFAULT '',
    prev_secret_enc        TEXT NOT NULL DEFAULT '',
    prev_secret_expires_at TIMESTAMPTZ,
    crypto_suite           VARCHAR(64) NOT NULL DEFAULT 'aes-256-gcm',
    status                 VARCHAR(32) NOT NULL DEFAULT 'provisioned',
    online                 BOOLEAN NOT NULL DEFAULT FALSE,
    auth_type              VARCHAR(32) NOT NULL DEFAULT 'secret',
    product_key            VARCHAR(128) NOT NULL DEFAULT '',
    metadata               JSONB NOT NULL DEFAULT '{}'::jsonb,
    activated_at           TIMESTAMPTZ,
    last_seen_at           TIMESTAMPTZ,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sys_devices_product ON sys_devices (product_id);
CREATE INDEX IF NOT EXISTS idx_sys_devices_status ON sys_devices (status);
CREATE INDEX IF NOT EXISTS idx_sys_devices_last_seen ON sys_devices (last_seen_at DESC);

CREATE TABLE IF NOT EXISTS sys_sinks (
    id                VARCHAR(64) PRIMARY KEY,
    name              VARCHAR(128) NOT NULL,
    type              VARCHAR(64) NOT NULL,
    enabled           BOOLEAN NOT NULL DEFAULT TRUE,
    config_enc        TEXT NOT NULL DEFAULT '',
    max_backlog_count BIGINT NOT NULL DEFAULT 500000,
    max_backlog_bytes BIGINT NOT NULL DEFAULT 536870912,
    ttl_seconds       INTEGER NOT NULL DEFAULT 259200,
    overflow_policy   VARCHAR(32) NOT NULL DEFAULT 'dead_letter',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS sys_routes (
    id         VARCHAR(64) PRIMARY KEY,
    name       VARCHAR(128) NOT NULL,
    product_id VARCHAR(64) NOT NULL DEFAULT '',
    device_id  VARCHAR(64) NOT NULL DEFAULT '',
    protocol   VARCHAR(64) NOT NULL DEFAULT '',
    sink_id    VARCHAR(64) NOT NULL REFERENCES sys_sinks(id) ON DELETE CASCADE,
    enabled    BOOLEAN NOT NULL DEFAULT TRUE,
    priority   INTEGER NOT NULL DEFAULT 100,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sys_routes_sink ON sys_routes (sink_id);

CREATE TABLE IF NOT EXISTS sys_outbox (
    id            BIGSERIAL PRIMARY KEY,
    sink_id       VARCHAR(64) NOT NULL REFERENCES sys_sinks(id) ON DELETE CASCADE,
    dedup_key     VARCHAR(128) NOT NULL,
    device_id     VARCHAR(64) NOT NULL,
    product_id    VARCHAR(64) NOT NULL DEFAULT '',
    payload       JSONB NOT NULL,
    status        VARCHAR(32) NOT NULL DEFAULT 'pending',
    retry_count   INTEGER NOT NULL DEFAULT 0,
    max_retries   INTEGER NOT NULL DEFAULT 20,
    next_retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expire_at     TIMESTAMPTZ NOT NULL,
    last_error    TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (sink_id, dedup_key)
);

CREATE INDEX IF NOT EXISTS idx_sys_outbox_dispatch ON sys_outbox (sink_id, status, next_retry_at);
CREATE INDEX IF NOT EXISTS idx_sys_outbox_status_updated ON sys_outbox (status, updated_at);
CREATE INDEX IF NOT EXISTS idx_sys_outbox_expire ON sys_outbox (expire_at);

CREATE TABLE IF NOT EXISTS sys_claim_tokens (
    token_hash   VARCHAR(128) PRIMARY KEY,
    token_prefix VARCHAR(32) NOT NULL,
    device_id    VARCHAR(64) NOT NULL,
    product_id   VARCHAR(64) NOT NULL REFERENCES sys_products(id) ON DELETE RESTRICT,
    protocol     VARCHAR(64) NOT NULL DEFAULT 'mqtt_std',
    issue_cert   BOOLEAN NOT NULL DEFAULT FALSE,
    status       VARCHAR(32) NOT NULL DEFAULT 'unused',
    expires_at   TIMESTAMPTZ NOT NULL,
    claimed_at   TIMESTAMPTZ,
    claimed_ip   VARCHAR(64) NOT NULL DEFAULT '',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sys_claim_tokens_device ON sys_claim_tokens (device_id, status);

CREATE TABLE IF NOT EXISTS sys_device_certs (
    serial             VARCHAR(64) PRIMARY KEY,
    device_id          VARCHAR(64) NOT NULL REFERENCES sys_devices(id) ON DELETE CASCADE,
    subject            VARCHAR(255) NOT NULL,
    fingerprint_sha256 VARCHAR(128) NOT NULL,
    cert_pem           TEXT NOT NULL,
    status             VARCHAR(32) NOT NULL DEFAULT 'active',
    not_before         TIMESTAMPTZ NOT NULL,
    not_after          TIMESTAMPTZ NOT NULL,
    revoked_at         TIMESTAMPTZ,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sys_device_certs_device ON sys_device_certs (device_id, status);

CREATE TABLE IF NOT EXISTS sys_audit_logs (
    id          BIGSERIAL PRIMARY KEY,
    actor       VARCHAR(128) NOT NULL,
    action      VARCHAR(64) NOT NULL,
    target_type VARCHAR(64) NOT NULL,
    target_id   VARCHAR(128) NOT NULL,
    result      VARCHAR(32) NOT NULL,
    remote_ip   VARCHAR(64) NOT NULL DEFAULT '',
    detail      JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sys_audit_logs_created ON sys_audit_logs (created_at DESC);

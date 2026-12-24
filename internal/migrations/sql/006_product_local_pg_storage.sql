-- 006_product_local_pg_storage.sql: Product-level local PostgreSQL wide-table storage flag,
-- active outbox backlog partial index, v2.0.0 pg_local_wide rule migration, and fresh-install defaults.

ALTER TABLE sys_products
    ADD COLUMN IF NOT EXISTS local_pg_enabled BOOLEAN NOT NULL DEFAULT FALSE;

-- Partial index for fast active backlog probes without scanning delivered/dead_letter rows.
CREATE INDEX IF NOT EXISTS idx_sys_outbox_active_backlog
    ON sys_outbox (sink_id)
    WHERE status IN ('pending', 'processing', 'retrying');

-- Upgrade from v2.0.0: auto-migrate enabled global wildcard pg_local_wide routes to product-level local_pg_enabled.
UPDATE sys_products
SET local_pg_enabled = TRUE,
    updated_at = NOW()
WHERE EXISTS (
    SELECT 1
    FROM sys_routes r
    JOIN sys_sinks s ON s.id = r.sink_id
    WHERE s.enabled = TRUE
      AND r.enabled = TRUE
      AND LOWER(s.type) IN ('pg_local_wide', 'pg_local', 'local_pg')
      AND r.product_id IN ('', '*')
      AND COALESCE(r.group_id, '') IN ('', '*')
      AND r.device_id IN ('', '*')
      AND r.protocol IN ('', '*')
);

-- Upgrade from v2.0.0: auto-migrate enabled product-wide pg_local_wide routes (without group/device/protocol narrowing).
UPDATE sys_products p
SET local_pg_enabled = TRUE,
    updated_at = NOW()
FROM sys_routes r
JOIN sys_sinks s ON s.id = r.sink_id
WHERE s.enabled = TRUE
  AND r.enabled = TRUE
  AND LOWER(s.type) IN ('pg_local_wide', 'pg_local', 'local_pg')
  AND r.product_id = p.id
  AND COALESCE(r.group_id, '') IN ('', '*')
  AND r.device_id IN ('', '*')
  AND r.protocol IN ('', '*');

-- Disable migrated product-wide / global wildcard pg_local_wide routes (never DELETE user records).
UPDATE sys_routes r
SET enabled = FALSE,
    updated_at = NOW()
FROM sys_sinks s
WHERE r.sink_id = s.id
  AND r.enabled = TRUE
  AND LOWER(s.type) IN ('pg_local_wide', 'pg_local', 'local_pg')
  AND COALESCE(r.group_id, '') IN ('', '*')
  AND r.device_id IN ('', '*')
  AND r.protocol IN ('', '*');

-- Disable legacy pg_local_wide sinks only when no enabled routes remain AND no in-flight outbox rows are pending drain.
UPDATE sys_sinks s
SET enabled = FALSE,
    updated_at = NOW()
WHERE s.enabled = TRUE
  AND LOWER(s.type) IN ('pg_local_wide', 'pg_local', 'local_pg')
  AND NOT EXISTS (
      SELECT 1 FROM sys_routes r
      WHERE r.sink_id = s.id AND r.enabled = TRUE
  )
  AND NOT EXISTS (
      SELECT 1 FROM sys_outbox o
      WHERE o.sink_id = s.id AND o.status IN ('pending', 'processing', 'retrying')
  );

-- Fresh-install default: enable the 4 pre-seeded products whose physical wide tables/views are pre-created by 002.
-- Guarded by NOT EXISTS on sys_devices and sys_sinks so existing v2.0.0 deployments are never altered unexpectedly.
UPDATE sys_products
SET local_pg_enabled = TRUE,
    updated_at = NOW()
WHERE id IN ('dtu_temperature', 'sensor_env', 'vehicle_gps', 'device_telemetry')
  AND NOT EXISTS (SELECT 1 FROM sys_devices)
  AND NOT EXISTS (SELECT 1 FROM sys_sinks);

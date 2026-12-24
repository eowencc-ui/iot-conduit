-- 012_product_business_ack.sql
-- Opt-in per-product downstream Business ACK setting (disabled by default for legacy device compatibility).

ALTER TABLE sys_products
    ADD COLUMN IF NOT EXISTS business_ack_enabled BOOLEAN NOT NULL DEFAULT FALSE;

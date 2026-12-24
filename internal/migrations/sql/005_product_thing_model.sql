-- 005_product_thing_model.sql: Pure business Thing Model properties on sys_products

ALTER TABLE sys_products
    ADD COLUMN IF NOT EXISTS properties JSONB NOT NULL DEFAULT '[]'::jsonb;

UPDATE sys_products
SET properties = COALESCE((
    SELECT jsonb_agg(
        jsonb_build_object(
            'identifier', elem->>'name',
            'name', COALESCE(NULLIF(elem->>'description', ''), elem->>'name'),
            'data_type', CASE upper(COALESCE(elem->>'type', ''))
                WHEN 'BIGINT' THEN 'int'
                WHEN 'BOOLEAN' THEN 'bool'
                WHEN 'TEXT' THEN 'string'
                ELSE 'decimal'
            END,
            'unit', COALESCE(elem->>'unit', ''),
            'access_mode', 'rw',
            'description', COALESCE(elem->>'description', '')
        )
    )
    FROM jsonb_array_elements(COALESCE(fixed_columns, '[]'::jsonb)) AS elem
), '[]'::jsonb)
WHERE jsonb_array_length(COALESCE(properties, '[]'::jsonb)) = 0
  AND jsonb_array_length(COALESCE(fixed_columns, '[]'::jsonb)) > 0;

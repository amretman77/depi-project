-- =====================================================================
-- Load: gold.dim_product
--
-- Depends on: gold.dim_product (DDL), silver.products
-- Strategy : Insert the Unknown member once, then UPSERT products by the
--            natural key product_id. Existing surrogate product_keys are
--            kept stable for fact loads and retries.
--
-- Note     : Rows with a NULL product_id are skipped to avoid duplicate
--            NULL natural keys on retries. The Unknown member (-1) is the
--            intended representation for unknown products.
-- =====================================================================

-- ---- Unknown member ----
INSERT INTO gold.dim_product
    (product_key, product_id, name, brand, category, department,
     retail_price, cost)
OVERRIDING SYSTEM VALUE
VALUES (-1, NULL, 'Unknown', 'Unknown', 'Unknown', 'Unknown', NULL, NULL)
ON CONFLICT DO NOTHING;

-- ---- Products ----
INSERT INTO gold.dim_product
    (product_id, name, brand, category, department, retail_price, cost)
SELECT id, name, brand, category, department, retail_price, cost
FROM silver.products
WHERE id IS NOT NULL
ON CONFLICT (product_id) DO UPDATE SET
    name         = EXCLUDED.name,
    brand        = EXCLUDED.brand,
    category     = EXCLUDED.category,
    department   = EXCLUDED.department,
    retail_price = EXCLUDED.retail_price,
    cost         = EXCLUDED.cost;

-- =====================================================================
-- Load: gold.dim_distribution_center
--
-- Depends on: gold.dim_distribution_center (DDL),
--             silver.distribution_centers
-- Strategy : UPSERT distribution centers by the natural key dc_id.
--            Existing surrogate dc_keys are kept stable for fact loads.
--
-- Note     : The original script has no Unknown member for this
--            dimension. inventory_items without a matching distribution
--            center are intentionally dropped by fact_inventory's inner
--            join. That behavior is preserved.
-- =====================================================================

INSERT INTO gold.dim_distribution_center (dc_id, name)
SELECT id, name
FROM silver.distribution_centers
WHERE id IS NOT NULL
ON CONFLICT (dc_id) DO UPDATE SET
    name = EXCLUDED.name;

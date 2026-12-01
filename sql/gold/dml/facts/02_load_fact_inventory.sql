-- =====================================================================
-- Load: gold.fact_inventory
--
-- Grain    : One row per inventory item.
-- Depends  : gold.dim_product, gold.dim_distribution_center, gold.dim_date,
--            silver.inventory_items
-- Strategy : UPSERT by the inventory_item_id primary key. A retry updates
--            the existing row instead of inserting a duplicate.
--
-- Business rules preserved from the original script:
--   * cost is the inventory unit cost;
--   * missing sold dates use the Unknown date (-1);
--   * is_sold = 1 when sold_at is present, otherwise 0.
-- =====================================================================

INSERT INTO gold.fact_inventory
    (inventory_item_id, product_key, dc_key, created_date_key,
     sold_date_key, cost, available, is_sold)
SELECT ii.id,
       dp.product_key,
       dc.dc_key,
       TO_CHAR(ii.created_at, 'YYYYMMDD')::INT,
       COALESCE(TO_CHAR(ii.sold_at, 'YYYYMMDD')::INT, -1),
       ii.cost,
       ii.available,
       CASE WHEN ii.sold_at IS NULL THEN 0 ELSE 1 END
FROM silver.inventory_items ii
JOIN gold.dim_product dp             ON dp.product_id = ii.product_id
JOIN gold.dim_distribution_center dc ON dc.dc_id      = ii.product_distribution_center_id
ON CONFLICT (inventory_item_id) DO UPDATE SET
    product_key      = EXCLUDED.product_key,
    dc_key           = EXCLUDED.dc_key,
    created_date_key = EXCLUDED.created_date_key,
    sold_date_key    = EXCLUDED.sold_date_key,
    cost             = EXCLUDED.cost,
    available        = EXCLUDED.available,
    is_sold          = EXCLUDED.is_sold;

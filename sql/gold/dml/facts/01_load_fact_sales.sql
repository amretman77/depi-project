-- =====================================================================
-- Load: gold.fact_sales
--
-- Grain    : One row per order item.
-- Depends  : gold.dim_user, gold.dim_product, gold.dim_date,
--            silver.order_items, silver.orders, silver.products,
--            silver.inventory_items
-- Strategy : UPSERT by the order_item_id primary key. A retry updates the
--            existing row instead of inserting a duplicate.
--
-- Business rules preserved from the original script:
--   * cost comes from the actual inventory unit, falling back to the
--     product catalog cost;
--   * missing shipped/delivered/returned dates use the Unknown date (-1);
--   * profit = sale_price - cost.
-- =====================================================================

INSERT INTO gold.fact_sales
    (order_item_id, order_id, inventory_item_id, user_key, product_key,
     order_date_key, shipped_date_key, delivered_date_key, returned_date_key,
     status, sale_price, cost, profit)
SELECT oi.id,
       oi.order_id,
       oi.inventory_item_id,
       du.user_key,
       dp.product_key,
       TO_CHAR(o.created_at, 'YYYYMMDD')::INT,
       COALESCE(TO_CHAR(o.shipped_at,   'YYYYMMDD')::INT, -1),
       COALESCE(TO_CHAR(o.delivered_at, 'YYYYMMDD')::INT, -1),
       COALESCE(TO_CHAR(o.returned_at,  'YYYYMMDD')::INT, -1),
       o.status,
       oi.sale_price,
       COALESCE(ii.cost, p.cost),
       oi.sale_price - COALESCE(ii.cost, p.cost)
FROM silver.order_items oi
JOIN silver.orders o                  ON o.order_id   = oi.order_id
JOIN silver.products p                ON p.id         = oi.product_id
JOIN gold.dim_user du                 ON du.user_id   = o.user_id
JOIN gold.dim_product dp              ON dp.product_id = oi.product_id
LEFT JOIN silver.inventory_items ii   ON ii.id        = oi.inventory_item_id
ON CONFLICT (order_item_id) DO UPDATE SET
    order_id           = EXCLUDED.order_id,
    inventory_item_id  = EXCLUDED.inventory_item_id,
    user_key           = EXCLUDED.user_key,
    product_key        = EXCLUDED.product_key,
    order_date_key     = EXCLUDED.order_date_key,
    shipped_date_key   = EXCLUDED.shipped_date_key,
    delivered_date_key = EXCLUDED.delivered_date_key,
    returned_date_key  = EXCLUDED.returned_date_key,
    status             = EXCLUDED.status,
    sale_price         = EXCLUDED.sale_price,
    cost               = EXCLUDED.cost,
    profit             = EXCLUDED.profit;

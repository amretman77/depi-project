SELECT
    dc.name      AS distribution_center,
    dp.department,
    dp.category,
    COUNT(*)                                                     AS total_items,
    SUM(fi.is_sold)                                              AS sold_items,
    COUNT(*) - SUM(fi.is_sold)                                   AS in_stock_items,
    ROUND(SUM(fi.is_sold)::numeric / NULLIF(COUNT(*), 0) * 100, 2) AS sold_pct,
    SUM(fi.cost) FILTER (WHERE fi.is_sold = 0)                   AS in_stock_cost
FROM {{ source('gold', 'fact_inventory') }} fi
JOIN {{ source('gold', 'dim_distribution_center') }} dc ON dc.dc_key = fi.dc_key
JOIN {{ source('gold', 'dim_product') }} dp             ON dp.product_key = fi.product_key
GROUP BY dc.name, dp.department, dp.category

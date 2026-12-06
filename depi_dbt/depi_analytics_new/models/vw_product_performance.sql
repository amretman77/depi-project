SELECT
    dp.product_id,
    dp.name         AS product_name,
    dp.brand,
    dp.category,
    dp.department,
    COUNT(*)                                                       AS items_sold,
    SUM(fs.sale_price)                                             AS revenue,
    SUM(fs.profit)                                                 AS profit,
    ROUND(SUM(fs.profit) / NULLIF(SUM(fs.sale_price), 0) * 100, 2) AS margin_pct,
    COUNT(*) FILTER (WHERE fs.returned_date_key > 0)                                    AS returned_items,
    ROUND(COUNT(*) FILTER (WHERE fs.returned_date_key > 0)::numeric / NULLIF(COUNT(*), 0) * 100, 2) AS return_rate_pct
FROM {{ source('gold', 'fact_sales') }} fs
JOIN {{ source('gold', 'dim_product') }} dp ON dp.product_key = fs.product_key
GROUP BY dp.product_id, dp.name, dp.brand, dp.category, dp.department

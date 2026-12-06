SELECT
    dd.year,
    dd.month,
    dd.month_name,
    COUNT(DISTINCT fs.order_id)                                   AS orders,
    COUNT(*)                                                      AS items_sold,
    COUNT(DISTINCT fs.user_key)                                   AS customers,
    SUM(fs.sale_price)                                            AS revenue,
    SUM(fs.profit)                                                AS profit,
    ROUND(SUM(fs.profit) / NULLIF(SUM(fs.sale_price), 0) * 100, 2) AS margin_pct,
    ROUND(SUM(fs.sale_price) / NULLIF(COUNT(DISTINCT fs.order_id), 0), 2) AS avg_order_value
FROM {{ source('gold', 'fact_sales') }} fs
JOIN {{ source('gold', 'dim_date') }} dd ON dd.date_key = fs.order_date_key
GROUP BY dd.year, dd.month, dd.month_name

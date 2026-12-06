SELECT
    dp.brand,

    COUNT(DISTINCT fs.product_key) AS total_products,
    COUNT(DISTINCT fs.order_id) AS total_orders,

    SUM(fs.sale_price) AS total_revenue,
    SUM(fs.cost) AS total_cost,
    SUM(fs.profit) AS total_profit,

    ROUND(
        SUM(fs.profit) * 100.0 /
        NULLIF(SUM(fs.sale_price), 0),
        2
    ) AS profit_margin_pct

FROM {{ source('gold', 'fact_sales') }} fs

JOIN {{ source('gold', 'dim_product') }} dp
    ON fs.product_key = dp.product_key

GROUP BY dp.brand

ORDER BY total_profit DESC

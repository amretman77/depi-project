SELECT
    cs.age_group,

    COUNT(DISTINCT cs.user_id) AS total_customers,
    COUNT(DISTINCT o.order_id) AS total_orders,
    COALESCE(SUM(o.items), 0) AS total_items,
    COALESCE(SUM(o.revenue), 0) AS total_revenue,
    COALESCE(SUM(o.profit), 0) AS total_profit,

    ROUND(
        COALESCE(SUM(o.revenue), 0) * 100.0 /
        NULLIF(SUM(SUM(o.revenue)) OVER (), 0),
        2
    ) AS revenue_percentage

FROM {{ ref('vw_customer_segments') }} cs

LEFT JOIN {{ ref('vw_orders') }} o
    ON cs.user_id = o.user_id

GROUP BY cs.age_group

ORDER BY total_revenue DESC

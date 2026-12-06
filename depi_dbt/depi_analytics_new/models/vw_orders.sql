WITH orders AS (
    SELECT
        order_id,
        MIN(user_key)                                  AS user_key,
        MIN(order_date_key)                            AS order_date_key,
        MIN(NULLIF(shipped_date_key, -1))              AS shipped_date_key,
        MIN(NULLIF(delivered_date_key, -1))            AS delivered_date_key,
        MIN(NULLIF(returned_date_key, -1))             AS returned_date_key,
        MIN(status)                                    AS status,
        COUNT(*)                                       AS items,
        COUNT(DISTINCT product_key)                    AS distinct_products,
        COUNT(*) FILTER (WHERE returned_date_key > 0)  AS returned_items,
        SUM(sale_price)                                AS revenue,
        SUM(cost)                                      AS cost,
        SUM(profit)                                    AS profit
    FROM {{ source('gold', 'fact_sales') }}
    GROUP BY order_id
)
SELECT
    o.order_id,
    du.user_id,
    du.full_name,
    od.full_date                          AS order_date,
    sd.full_date                          AS shipped_date,
    dd.full_date                          AS delivered_date,
    rd.full_date                          AS returned_date,
    o.status,
    o.items,
    o.distinct_products,
    o.returned_items,
    o.revenue,
    o.cost,
    o.profit,
    ROUND(o.profit / NULLIF(o.revenue, 0) * 100, 2) AS margin_pct,
    sd.full_date - od.full_date           AS days_to_ship,
    dd.full_date - od.full_date           AS days_to_deliver
FROM orders o
JOIN {{ source('gold', 'dim_user') }} du       ON du.user_key = o.user_key
LEFT JOIN {{ source('gold', 'dim_date') }} od  ON od.date_key = o.order_date_key
LEFT JOIN {{ source('gold', 'dim_date') }} sd  ON sd.date_key = o.shipped_date_key
LEFT JOIN {{ source('gold', 'dim_date') }} dd  ON dd.date_key = o.delivered_date_key
LEFT JOIN {{ source('gold', 'dim_date') }} rd  ON rd.date_key = o.returned_date_key

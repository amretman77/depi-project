WITH spend AS (
    SELECT
        user_key,
        COUNT(DISTINCT order_id) AS orders,
        COUNT(*)                 AS items,
        SUM(sale_price)          AS revenue,
        SUM(profit)              AS profit
    FROM {{ source('gold', 'fact_sales') }}
    GROUP BY user_key
)
SELECT
    du.user_id,
    du.full_name,
    du.gender,
    du.age_group,
    du.acquisition_source,
    s.orders,
    s.items,
    s.revenue,
    s.profit,
    ca.first_order_date,
    ca.last_order_date,
    ca.days_since_last_order,
    ca.is_active,
    CASE
        WHEN ca.is_active = 0 THEN 'Churned'
        WHEN s.orders >= 3    THEN 'Loyal'
        WHEN s.orders = 2     THEN 'Returning'
        ELSE 'New'
    END AS segment
FROM spend s
JOIN {{ source('gold', 'dim_user') }} du ON du.user_key = s.user_key
JOIN {{ ref('vw_customer_activity') }} ca ON ca.user_id = du.user_id

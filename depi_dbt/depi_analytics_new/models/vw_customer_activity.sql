SELECT
    du.user_id,
    MIN(dd.full_date) AS first_order_date,
    MAX(dd.full_date) AS last_order_date,
    DATE '2022-06-08' - MAX(dd.full_date) AS days_since_last_order,

    CASE
        WHEN DATE '2022-06-08' - MAX(dd.full_date) < 365 THEN 1
        ELSE 0
    END::INT AS is_active

FROM {{ source('gold', 'fact_sales') }} fs
JOIN {{ source('gold', 'dim_user') }} du
    ON du.user_key = fs.user_key
JOIN {{ source('gold', 'dim_date') }} dd
    ON dd.date_key = fs.order_date_key

GROUP BY du.user_id

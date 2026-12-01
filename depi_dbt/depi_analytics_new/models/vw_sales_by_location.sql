SELECT
    dl.country,
    dl.state,
    dl.city,
    COUNT(DISTINCT fs.user_key)  AS customers,
    COUNT(DISTINCT fs.order_id)  AS orders,
    SUM(fs.sale_price)           AS revenue,
    SUM(fs.profit)               AS profit
FROM gold.fact_sales fs
JOIN gold.dim_user du     ON du.user_key = fs.user_key
JOIN gold.dim_location dl ON dl.location_key = du.location_key
GROUP BY dl.country, dl.state, dl.city

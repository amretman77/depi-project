-- =====================================================================
-- View: gold.vw_customer_activity
--
-- Depends on: gold.fact_sales, gold.dim_user, gold.dim_date
-- Strategy : CREATE OR REPLACE VIEW, so the view can be refreshed after
--            every fact load without dropping it.
--
-- Business rules preserved from the original script:
--   * one row per user_id;
--   * first/last order dates come from the order date dimension;
--   * days_since_last_order uses the fixed analysis date 2022-06-08;
--   * is_active = 1 when the last order is less than 365 days old.
-- =====================================================================

CREATE OR REPLACE VIEW gold.vw_customer_activity AS
SELECT
    du.user_id,
    MIN(dd.full_date) AS first_order_date,
    MAX(dd.full_date) AS last_order_date,
    DATE '2022-06-08' - MAX(dd.full_date) AS days_since_last_order,

    CASE
        WHEN DATE '2022-06-08' - MAX(dd.full_date) < 365 THEN 1
        ELSE 0
    END::INT AS is_active

FROM gold.fact_sales fs
JOIN gold.dim_user du
    ON du.user_key = fs.user_key
JOIN gold.dim_date dd
    ON dd.date_key = fs.order_date_key

GROUP BY du.user_id;
-- dynamic reference date: replace DATE '2022-06-08' with CURRENT_DATE

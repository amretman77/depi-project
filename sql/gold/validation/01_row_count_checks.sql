-- =====================================================================
-- Validation: row-count checks against the original source snapshot
--
-- Depends on: all Gold tables and gold.vw_customer_activity
-- Safety    : Read-only. No data is changed.
--
-- NOTE: The expected values below are the counts from the original
--       dataset snapshot. They are useful as a one-time sanity check
--       after the initial full load. For ongoing or incremental runs,
--       use 02_data_quality_checks.sql, which compares Gold against the
--       current Silver row counts instead of hard-coded values.
-- =====================================================================

SELECT 'fact_sales'     AS tbl, COUNT(*) AS rows, 180952  AS expected FROM gold.fact_sales
UNION ALL SELECT 'fact_inventory', COUNT(*), 487901  FROM gold.fact_inventory
UNION ALL SELECT 'fact_events',    COUNT(*), 2420738 FROM gold.fact_events
UNION ALL SELECT 'dim_user',       COUNT(*), 100001  FROM gold.dim_user          -- 100,000 + Guest
UNION ALL SELECT 'dim_product',    COUNT(*), 29121   FROM gold.dim_product       -- 29,120 + Unknown
UNION ALL SELECT 'vw_customer_activity', COUNT(*), 79894 FROM gold.vw_customer_activity;

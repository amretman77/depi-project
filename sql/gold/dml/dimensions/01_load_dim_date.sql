-- =====================================================================
-- Load: gold.dim_date
--
-- Depends on: gold.dim_date (DDL), silver.users, silver.orders,
--             silver.inventory_items, silver.events
-- Strategy : Insert the Unknown member once, then insert calendar dates
--            for the full observed date range. ON CONFLICT DO NOTHING
--            makes the load safe to retry.
-- =====================================================================

-- ---- Unknown member ----
INSERT INTO gold.dim_date
    (date_key, full_date, day, month, month_name, quarter, year, weekday)
VALUES
    (-1, NULL, NULL, NULL, 'Unknown', NULL, NULL, 'Unknown')
ON CONFLICT (date_key) DO NOTHING;

-- ---- Calendar dates (one row per day in the observed source range) ----
INSERT INTO gold.dim_date
    (date_key, full_date, day, month, month_name, quarter, year, weekday)
SELECT TO_CHAR(d, 'YYYYMMDD')::INT,
       d::DATE,
       EXTRACT(DAY     FROM d),
       EXTRACT(MONTH   FROM d),
       TO_CHAR(d, 'FMMonth'),
       EXTRACT(QUARTER FROM d),
       EXTRACT(YEAR    FROM d),
       TO_CHAR(d, 'FMDay')
FROM generate_series(
        (SELECT LEAST(
                    (SELECT MIN(created_at) FROM silver.users),
                    (SELECT MIN(created_at) FROM silver.orders),
                    (SELECT MIN(created_at) FROM silver.inventory_items),
                    (SELECT MIN(created_at) FROM silver.events)))::DATE,
        (SELECT GREATEST(
                    (SELECT MAX(created_at)   FROM silver.users),
                    (SELECT MAX(created_at)   FROM silver.orders),
                    (SELECT MAX(shipped_at)   FROM silver.orders),
                    (SELECT MAX(delivered_at) FROM silver.orders),
                    (SELECT MAX(returned_at)  FROM silver.orders),
                    (SELECT MAX(sold_at)      FROM silver.inventory_items),
                    (SELECT MAX(created_at)   FROM silver.events)))::DATE,
        INTERVAL '1 day') AS d
ON CONFLICT (date_key) DO NOTHING;

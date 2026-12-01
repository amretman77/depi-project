-- =====================================================================
-- Validation: data-quality checks for ongoing / incremental loads
--
-- Depends on: all Gold tables and the silver source tables.
-- Safety    : Read-only. No data is changed.
--
-- The first group compares Gold row counts with the current Silver source
-- counts. The second group checks that fact rows can reach every dimension
-- they reference. Every row should have status = 'PASS'.
--
-- Dimension counts that involve cross-source de-duplication (dim_location)
-- or a generated calendar (dim_date) are intentionally not compared here.
-- =====================================================================

WITH checks AS (
    -- -----------------------------------------------------------------
    -- Row-count comparisons: Gold facts vs current Silver sources
    -- -----------------------------------------------------------------
    SELECT 'fact_sales rows vs silver.order_items' AS check_name,
           (SELECT COUNT(*) FROM gold.fact_sales)::BIGINT AS value,
           (SELECT COUNT(*) FROM silver.order_items)::BIGINT AS expected

    UNION ALL
    SELECT 'fact_inventory rows vs silver.inventory_items',
           (SELECT COUNT(*) FROM gold.fact_inventory)::BIGINT,
           (SELECT COUNT(*) FROM silver.inventory_items)::BIGINT

    UNION ALL
    SELECT 'fact_events rows vs silver.events',
           (SELECT COUNT(*) FROM gold.fact_events)::BIGINT,
           (SELECT COUNT(*) FROM silver.events)::BIGINT

    -- -----------------------------------------------------------------
    -- Dimension counts: Gold dimensions vs current Silver sources
    -- -----------------------------------------------------------------
    UNION ALL
    SELECT 'dim_user rows vs distinct silver.users + Guest',
           (SELECT COUNT(*) FROM gold.dim_user)::BIGINT,
           ((SELECT COUNT(DISTINCT id) FROM silver.users WHERE id IS NOT NULL) + 1)::BIGINT

    UNION ALL
    SELECT 'dim_product rows vs distinct silver.products + Unknown',
           (SELECT COUNT(*) FROM gold.dim_product)::BIGINT,
           ((SELECT COUNT(DISTINCT id) FROM silver.products WHERE id IS NOT NULL) + 1)::BIGINT

    UNION ALL
    SELECT 'dim_distribution_center rows vs distinct silver.distribution_centers',
           (SELECT COUNT(*) FROM gold.dim_distribution_center)::BIGINT,
           (SELECT COUNT(DISTINCT id) FROM silver.distribution_centers WHERE id IS NOT NULL)::BIGINT

    UNION ALL
    SELECT 'dim_event_profile rows vs distinct silver.events profiles',
           (SELECT COUNT(*) FROM gold.dim_event_profile)::BIGINT,
           (SELECT COUNT(*) FROM (
                SELECT DISTINCT
                       COALESCE(event_type, 'Unknown'),
                       COALESCE(browser, 'Unknown'),
                       COALESCE(traffic_source, 'Unknown')
                FROM silver.events
            ) profiles)::BIGINT

    -- -----------------------------------------------------------------
    -- Referential-integrity checks: fact rows with a missing dimension
    -- -----------------------------------------------------------------
    UNION ALL
    SELECT 'fact_sales rows with an orphan dimension key',
           COUNT(*)::BIGINT,
           0::BIGINT
    FROM gold.fact_sales f
    LEFT JOIN gold.dim_user du    ON du.user_key     = f.user_key
    LEFT JOIN gold.dim_product dp ON dp.product_key  = f.product_key
    LEFT JOIN gold.dim_date od    ON od.date_key     = f.order_date_key
    LEFT JOIN gold.dim_date sd    ON sd.date_key     = f.shipped_date_key
    LEFT JOIN gold.dim_date dd    ON dd.date_key     = f.delivered_date_key
    LEFT JOIN gold.dim_date rd    ON rd.date_key     = f.returned_date_key
    WHERE du.user_key IS NULL
       OR dp.product_key IS NULL
       OR od.date_key IS NULL
       OR sd.date_key IS NULL
       OR dd.date_key IS NULL
       OR rd.date_key IS NULL

    UNION ALL
    SELECT 'fact_inventory rows with an orphan dimension key',
           COUNT(*)::BIGINT,
           0::BIGINT
    FROM gold.fact_inventory f
    LEFT JOIN gold.dim_product dp             ON dp.product_key = f.product_key
    LEFT JOIN gold.dim_distribution_center dc ON dc.dc_key      = f.dc_key
    LEFT JOIN gold.dim_date cd                ON cd.date_key    = f.created_date_key
    LEFT JOIN gold.dim_date sd                ON sd.date_key    = f.sold_date_key
    WHERE dp.product_key IS NULL
       OR dc.dc_key IS NULL
       OR cd.date_key IS NULL
       OR sd.date_key IS NULL

    UNION ALL
    SELECT 'fact_events rows with an orphan dimension key',
           COUNT(*)::BIGINT,
           0::BIGINT
    FROM gold.fact_events f
    LEFT JOIN gold.dim_user du           ON du.user_key          = f.user_key
    LEFT JOIN gold.dim_product dp        ON dp.product_key       = f.product_key
    LEFT JOIN gold.dim_location dl       ON dl.location_key      = f.location_key
    LEFT JOIN gold.dim_event_profile ep  ON ep.event_profile_key = f.event_profile_key
    LEFT JOIN gold.dim_date dd           ON dd.date_key          = f.date_key
    WHERE du.user_key IS NULL
       OR dp.product_key IS NULL
       OR dl.location_key IS NULL
       OR ep.event_profile_key IS NULL
       OR dd.date_key IS NULL
)
SELECT check_name,
       value,
       expected,
       CASE WHEN value = expected THEN 'PASS' ELSE 'CHECK' END AS status
FROM checks
ORDER BY check_name;

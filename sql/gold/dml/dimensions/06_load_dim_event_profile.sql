-- =====================================================================
-- Load: gold.dim_event_profile
--
-- Depends on: gold.dim_event_profile (DDL), silver.events
-- Strategy : Insert each distinct event_type / browser / traffic_source
--            combination once. ON CONFLICT DO NOTHING keeps existing
--            surrogate event_profile_keys stable across retries.
-- =====================================================================

INSERT INTO gold.dim_event_profile (event_type, browser, traffic_source)
SELECT DISTINCT
       COALESCE(event_type, 'Unknown'),
       COALESCE(browser, 'Unknown'),
       COALESCE(traffic_source, 'Unknown')
FROM silver.events
ON CONFLICT (event_type, browser, traffic_source) DO NOTHING;

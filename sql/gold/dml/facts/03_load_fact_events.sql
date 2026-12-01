-- =====================================================================
-- Load: gold.fact_events
--
-- Grain    : One row per event.
-- Depends  : gold.dim_user, gold.dim_product, gold.dim_location,
--            gold.dim_event_profile, gold.dim_date, silver.events
-- Strategy : UPSERT by the event_id primary key. A retry updates the
--            existing row instead of inserting a duplicate.
--
-- Business rules preserved from the original script:
--   * guests (unknown user) map to user_key -1;
--   * non-product events map to product_key -1;
--   * events without a known location map to location_key -1;
--   * location lookup uses one location_key per (city, state, postal_code),
--     choosing the lowest key to avoid duplicating events;
--   * only events with a matching event profile are loaded.
--
-- The original script built a temporary loc_map table plus an index for
-- the location lookup. The MATERIALIZED CTE below performs the same
-- aggregation once, without creating or dropping a temporary table.
-- =====================================================================

WITH loc_map AS MATERIALIZED (
    SELECT city, state, postal_code, MIN(location_key) AS location_key
    FROM gold.dim_location
    WHERE location_key <> -1
    GROUP BY city, state, postal_code
)
INSERT INTO gold.fact_events
    (event_id, session_id, user_key, product_key, location_key,
     event_profile_key, date_key, event_ts, sequence_number)
SELECT e.id,
       e.session_id,
       COALESCE(du.user_key, -1),                       -- guests -> -1
       COALESCE(dp.product_key, -1),                    -- non-product events -> -1
       COALESCE(lm.location_key, -1),
       ep.event_profile_key,
       TO_CHAR(e.created_at, 'YYYYMMDD')::INT,
       e.created_at,                                    -- event_ts
       e.sequence_number
FROM silver.events e
LEFT JOIN gold.dim_user du
       ON du.user_id = e.user_id
LEFT JOIN gold.dim_product dp
       ON dp.product_id = SUBSTRING(e.uri FROM '^/product/([0-9]+)')   -- adjust to your uri format
LEFT JOIN loc_map lm
       ON  lm.city        = COALESCE(NULLIF(e.city, 'null'), 'Unknown')
       AND lm.state       = COALESCE(e.state, 'Unknown')
       AND lm.postal_code = COALESCE(e.postal_code, 'Unknown')
JOIN gold.dim_event_profile ep
       ON  ep.event_type     = COALESCE(e.event_type, 'Unknown')
       AND ep.browser        = COALESCE(e.browser, 'Unknown')
       AND ep.traffic_source = COALESCE(e.traffic_source, 'Unknown')
ON CONFLICT (event_id) DO UPDATE SET
    session_id        = EXCLUDED.session_id,
    user_key          = EXCLUDED.user_key,
    product_key       = EXCLUDED.product_key,
    location_key      = EXCLUDED.location_key,
    event_profile_key = EXCLUDED.event_profile_key,
    date_key          = EXCLUDED.date_key,
    event_ts          = EXCLUDED.event_ts,
    sequence_number   = EXCLUDED.sequence_number;

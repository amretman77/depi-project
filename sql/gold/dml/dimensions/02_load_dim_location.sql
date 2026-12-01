-- =====================================================================
-- Load: gold.dim_location
--
-- Depends on: gold.dim_location (DDL), silver.users, silver.events
-- Strategy : Insert the Unknown member once, then locations from users,
--            then event-only locations. Existing rows are left untouched
--            so retries cannot create duplicates.
--
-- Note     : The events pass intentionally checks city/state/postal_code
--            only (not country), matching the original logic. Events have
--            no country, so they must reuse a location already covered by
--            users whenever possible.
-- =====================================================================

-- ---- Unknown member ----
INSERT INTO gold.dim_location (location_key, city, state, country, postal_code)
OVERRIDING SYSTEM VALUE
VALUES (-1, 'Unknown', 'Unknown', 'Unknown', 'Unknown')
ON CONFLICT DO NOTHING;

-- ---- Locations from users ("null" text cleaned to Unknown) ----
INSERT INTO gold.dim_location (city, state, country, postal_code)
SELECT DISTINCT
       COALESCE(NULLIF(city, 'null'), 'Unknown'),
       COALESCE(state, 'Unknown'),
       COALESCE(country, 'Unknown'),
       COALESCE(postal_code, 'Unknown')
FROM silver.users
ON CONFLICT DO NOTHING;

-- ---- Event-only locations (events has no country) ----
-- Add only combinations that users did not already cover.
INSERT INTO gold.dim_location (city, state, country, postal_code)
SELECT DISTINCT
       COALESCE(NULLIF(e.city, 'null'), 'Unknown'),
       COALESCE(e.state, 'Unknown'),
       'Unknown',
       COALESCE(e.postal_code, 'Unknown')
FROM silver.events e
WHERE NOT EXISTS (
        SELECT 1 FROM gold.dim_location l
        WHERE l.city        = COALESCE(NULLIF(e.city, 'null'), 'Unknown')
          AND l.state       = COALESCE(e.state, 'Unknown')
          AND l.postal_code = COALESCE(e.postal_code, 'Unknown'))
ON CONFLICT DO NOTHING;

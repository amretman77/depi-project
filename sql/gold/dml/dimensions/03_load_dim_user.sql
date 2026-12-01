-- =====================================================================
-- Load: gold.dim_user
--
-- Depends on: gold.dim_user (DDL), gold.dim_date, gold.dim_location,
--             silver.users
-- Strategy : Insert the Guest member once, then UPSERT users by the
--            natural key user_id. Existing surrogate user_keys are kept
--            stable, so facts can be reloaded without remapping.
--
-- Note     : Rows with a NULL user_id are skipped. PostgreSQL treats NULLs
--            as distinct in a UNIQUE constraint, so inserting them would
--            create duplicates on every retry. The Guest member (-1) is
--            the intended representation for unknown users.
-- =====================================================================

-- ---- Guest member ----
INSERT INTO gold.dim_user
    (user_key, user_id, full_name, age, age_group, gender,
     acquisition_source, created_date_key, location_key)
OVERRIDING SYSTEM VALUE
VALUES (-1, NULL, 'Guest', NULL, 'Unknown', 'Unknown', 'Unknown', -1, -1)
ON CONFLICT DO NOTHING;

-- ---- Users ----
INSERT INTO gold.dim_user
    (user_id, full_name, age, age_group, gender,
     acquisition_source, created_date_key, location_key)
SELECT u.id,
       u.full_name,
       u.age,
       CASE WHEN u.age < 18 THEN '12-17'
            WHEN u.age < 25 THEN '18-24'
            WHEN u.age < 35 THEN '25-34'
            WHEN u.age < 45 THEN '35-44'
            WHEN u.age < 55 THEN '45-54'
            WHEN u.age < 65 THEN '55-64'
            ELSE '65+' END,
       u.gender,
       u.traffic_source,
       TO_CHAR(u.created_at, 'YYYYMMDD')::INT,
       dl.location_key
FROM silver.users u
JOIN gold.dim_location dl
  ON  dl.city        = COALESCE(NULLIF(u.city, 'null'), 'Unknown')
  AND dl.state       = COALESCE(u.state, 'Unknown')
  AND dl.country     = COALESCE(u.country, 'Unknown')
  AND dl.postal_code = COALESCE(u.postal_code, 'Unknown')
WHERE u.id IS NOT NULL
ON CONFLICT (user_id) DO UPDATE SET
    full_name          = EXCLUDED.full_name,
    age                = EXCLUDED.age,
    age_group          = EXCLUDED.age_group,
    gender             = EXCLUDED.gender,
    acquisition_source = EXCLUDED.acquisition_source,
    created_date_key   = EXCLUDED.created_date_key,
    location_key       = EXCLUDED.location_key;

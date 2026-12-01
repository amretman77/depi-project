# Gold Layer — Galaxy Schema SQL

This directory contains the modular SQL for the Gold warehouse. It replaces the
original monolithic `galaxy_schema_etl.sql`, which combined DDL, dimension loads,
fact loads, a view, and sanity checks in one destructive script.

The scripts are split by responsibility so each operation can become an
independent Airflow task later:

```
sql/gold/
├── ddl/
│   └── 01_create_schema.sql
├── dml/
│   ├── dimensions/
│   │   ├── 01_load_dim_date.sql
│   │   ├── 02_load_dim_location.sql
│   │   ├── 03_load_dim_user.sql
│   │   ├── 04_load_dim_product.sql
│   │   ├── 05_load_dim_distribution_center.sql
│   │   └── 06_load_dim_event_profile.sql
│   └── facts/
│       ├── 01_load_fact_sales.sql
│       ├── 02_load_fact_inventory.sql
│       └── 03_load_fact_events.sql
├── views/
│   └── 01_create_vw_customer_activity.sql
├── validation/
│   ├── 01_row_count_checks.sql
│   └── 02_data_quality_checks.sql
└── README.md
```

## Safety guarantees

- **No `DROP SCHEMA`, `DROP TABLE`, `TRUNCATE`, or `DELETE`** in any script.
- The DDL uses `CREATE SCHEMA IF NOT EXISTS` and `CREATE TABLE IF NOT EXISTS`.
- Dimension loads use `ON CONFLICT`, keyed on natural/business keys, so existing
  surrogate keys are preserved.
- Fact loads use `ON CONFLICT (<primary key>) DO UPDATE`, so retries update the
  existing fact row instead of inserting a duplicate.
- The view uses `CREATE OR REPLACE VIEW`.
- Validation scripts are read-only.
- Therefore, Airflow retries and repeated local runs cannot delete existing Gold
  data and cannot create duplicate dimension or fact rows.

## Recommended execution order

| # | File | Purpose | Depends on | When to run |
|---|------|---------|------------|-------------|
| 1 | `ddl/01_create_schema.sql` | Create the `gold` schema and all dimension/fact tables. | PostgreSQL database | Initial setup; safe to re-run. |
| 2 | `dml/dimensions/01_load_dim_date.sql` | Load the calendar and Unknown date (-1). | `dim_date`, Silver `users`, `orders`, `inventory_items`, `events` | Before `dim_user`, `fact_sales`, `fact_inventory`, `fact_events`. |
| 3 | `dml/dimensions/02_load_dim_location.sql` | Load Unknown location, user locations, and event-only locations. | `dim_location`, Silver `users`, `events` | Before `dim_user`, `fact_events`. |
| 4 | `dml/dimensions/03_load_dim_user.sql` | Load Guest (-1) and upsert users. | `dim_user`, `dim_date`, `dim_location`, Silver `users` | Before `fact_sales`, `fact_events`. |
| 5 | `dml/dimensions/04_load_dim_product.sql` | Load Unknown product (-1) and upsert products. | `dim_product`, Silver `products` | Before `fact_sales`, `fact_inventory`, `fact_events`. |
| 6 | `dml/dimensions/05_load_dim_distribution_center.sql` | Upsert distribution centers. | `dim_distribution_center`, Silver `distribution_centers` | Before `fact_inventory`. |
| 7 | `dml/dimensions/06_load_dim_event_profile.sql` | Load distinct event profiles. | `dim_event_profile`, Silver `events` | Before `fact_events`. |
| 8 | `dml/facts/01_load_fact_sales.sql` | Upsert one row per order item. | All dimensions used by sales; Silver `order_items`, `orders`, `products`, `inventory_items` | After dimension loads. |
| 9 | `dml/facts/02_load_fact_inventory.sql` | Upsert one row per inventory item. | `dim_product`, `dim_distribution_center`, `dim_date`; Silver `inventory_items` | After dimension loads. |
| 10 | `dml/facts/03_load_fact_events.sql` | Upsert one row per event. | `dim_user`, `dim_product`, `dim_location`, `dim_event_profile`, `dim_date`; Silver `events` | After dimension loads. |
| 11 | `views/01_create_vw_customer_activity.sql` | Create or refresh `vw_customer_activity`. | `fact_sales`, `dim_user`, `dim_date` | After `fact_sales` load. |
| 12 | `validation/01_row_count_checks.sql` | Compare Gold counts with the original snapshot expectations. | All Gold tables and the view | After the initial full load; optional afterwards. |
| 13 | `validation/02_data_quality_checks.sql` | Compare Gold counts with current Silver counts and check fact-to-dimension integrity. | All Gold tables; Silver tables | After every Gold run. |

Run the scripts **top to bottom in the table order**. The same order is reflected
by the numeric prefixes inside each folder.

## Initial setup vs regular execution

### Initial setup

Run once on a new/empty Gold layer:

1. `ddl/01_create_schema.sql`
2. All dimension loads
3. All fact loads
4. The view
5. Both validation scripts

### Regular / Airflow execution

For a normal pipeline run, do **not** recreate the schema or tables. Run only:

1. Dimension loads whose source data changed (or all dimensions, which is safe)
2. Fact loads
3. The view refresh
4. `validation/02_data_quality_checks.sql`

The DDL script is still safe to include in a DAG (it is idempotent), but keeping
it outside the regular path makes the intent explicit.

## Dependencies

- `dim_user` requires `dim_date` and `dim_location`.
- `fact_sales` requires `dim_user`, `dim_product`, and `dim_date`.
- `fact_inventory` requires `dim_product`, `dim_distribution_center`, and `dim_date`.
- `fact_events` requires `dim_user`, `dim_product`, `dim_location`,
  `dim_event_profile`, and `dim_date`.
- `vw_customer_activity` requires `fact_sales`, `dim_user`, and `dim_date`.
- Validation requires all loaded tables and the view.

Loading a fact before its dimensions exist will fail on the foreign-key
constraints (or silently drop rows where the original load uses an inner join).

## Idempotency strategy

| Object | Natural key / conflict target | Strategy |
|--------|-------------------------------|----------|
| `dim_date` | `date_key` | `ON CONFLICT DO NOTHING` |
| `dim_location` | `(city, state, country, postal_code)` | `ON CONFLICT DO NOTHING` |
| `dim_user` | `user_id` | `ON CONFLICT (user_id) DO UPDATE` |
| `dim_product` | `product_id` | `ON CONFLICT (product_id) DO UPDATE` |
| `dim_distribution_center` | `dc_id` | `ON CONFLICT (dc_id) DO UPDATE` |
| `dim_event_profile` | `(event_type, browser, traffic_source)` | `ON CONFLICT DO NOTHING` |
| `fact_sales` | `order_item_id` | `ON CONFLICT (order_item_id) DO UPDATE` |
| `fact_inventory` | `inventory_item_id` | `ON CONFLICT (inventory_item_id) DO UPDATE` |
| `fact_events` | `event_id` | `ON CONFLICT (event_id) DO UPDATE` |
| `vw_customer_activity` | n/a | `CREATE OR REPLACE VIEW` |

Because dimensions are upserted on natural keys, their surrogate keys remain
stable. Fact loads resolve dimension keys from those natural keys, so a retry
updates the same fact row rather than remapping or duplicating it.

Rows with a `NULL` natural key are skipped in `dim_user`, `dim_product`, and
`dim_distribution_center`. PostgreSQL treats `NULL` values as distinct in a
`UNIQUE` constraint, so loading them would create a new duplicate on every retry.
The Unknown/Guest members cover those cases where the model has one.

## Known issues and preserved behavior from the original script

These are documented rather than changed, to avoid altering the original
business rules:

1. **Destructive rebuild removed.** The original file began with
   `DROP SCHEMA IF EXISTS gold CASCADE;`. That would erase the warehouse on every
   Airflow retry. It has been replaced with `CREATE SCHEMA/TABLE IF NOT EXISTS`.

2. **Non-idempotent inserts replaced.** The original plain `INSERT`s would fail on
   primary-key conflicts or duplicate dimension rows on a second run. The new
   loads use UPSERT / conflict handling.

3. **Hard-coded validation counts.** `validation/01_row_count_checks.sql` keeps
   the original expected counts from the source snapshot. Those values become
   stale as Silver grows; use `validation/02_data_quality_checks.sql` for ongoing
   runs.

4. **Temporary location table removed.** The original `fact_events` load created
   `loc_map` as a temporary table. Rerunning the file in the same session would
   fail because the temp table already existed. It is now a `MATERIALIZED` CTE
   with identical aggregation and no temporary-table creation/drop.

5. **`dim_location` de-duplicates events by city/state/postal only.** This is
   intentional because events have no country. Consequence: if a location first
   appears from events (country = `Unknown`), and a user later appears at the
   same city/state/postal with a real country, a second location row can be
   added. Facts are not duplicated, but the dimension can contain two rows for
   the same city/state/postal. This behavior is inherited and preserved.

6. **Fact loads use inner joins for required dimensions.** Source rows whose
   product, user, distribution center, or event profile is missing are dropped.
   This is why a fact count can be lower than its Silver source count. The
   original behavior is preserved.

7. **`dim_user.age_group` maps NULL age to `65+`.** In the original `CASE`, all
   comparisons with a `NULL` age evaluate to `NULL`, so the `ELSE '65+'` branch
   is used. Preserved as-is; flag this if unknown ages should be labeled
   differently.

8. **Fixed analysis date in the view.** `vw_customer_activity` still uses
   `DATE '2022-06-08'` for recency and `is_active`. The original script notes that
   this should become `CURRENT_DATE` for a dynamic pipeline. Preserved.

9. **No Unknown distribution center.** `fact_inventory` uses an inner join to
   `dim_distribution_center`, so inventory rows with an unknown/missing center are
   dropped. Preserved.

## Future Airflow integration

No DAG or Python file has been changed. When the DAG is updated later, each file
can be mapped to one `SQLExecuteQueryOperator` (or equivalent) task, for example:

```
create_schema
  → load_dim_date
  → load_dim_location
  → load_dim_user
  → load_dim_product
  → load_dim_distribution_center
  → load_dim_event_profile
  → load_fact_sales
  → load_fact_inventory
  → load_fact_events
  → refresh_customer_activity_view
  → run_data_quality_checks
```

The dimension tasks can run in parallel where their dependencies allow it. Fact
tasks must wait for their required dimension tasks. Validation must run last.

## Running a script manually

```bash
psql -h "$DB_HOST" -U "$DB_USER" -d "$DB_NAME" \
     -v ON_ERROR_STOP=1 \
     -f sql/gold/dml/facts/01_load_fact_sales.sql
```

Use `ON_ERROR_STOP=1` so a failed statement stops the script instead of leaving a
partially loaded task looking successful.

<div align="center">

<img src="docs/images/hero.svg" alt="DEPI E-Commerce Data Warehouse — from raw commerce data to trusted analytics" width="100%"/>

# DEPI E-Commerce Data Warehouse

**A medallion data platform on PostgreSQL: notebook-based cleaning, an incremental Silver load, a galaxy-schema Gold layer, ten dbt views, a three-page Power BI report, and a leakage-safe churn benchmark.**

<p>
  <img src="https://img.shields.io/badge/Python-3.13-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python 3.13"/>
  <img src="https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white" alt="PostgreSQL"/>
  <img src="https://img.shields.io/badge/Apache_Airflow-2.10.5-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white" alt="Apache Airflow"/>
  <img src="https://img.shields.io/badge/dbt-1.12-FF694B?style=for-the-badge&logo=dbt&logoColor=white" alt="dbt"/>
  <img src="https://img.shields.io/badge/Power_BI-3_pages-F2C811?style=for-the-badge&logo=powerbi&logoColor=black" alt="Power BI"/>
  <img src="https://img.shields.io/badge/scikit--learn-1.9-F7931E?style=for-the-badge&logo=scikitlearn&logoColor=white" alt="scikit-learn"/>
  <img src="https://img.shields.io/badge/Apache_Parquet-50ABF1?style=for-the-badge&logo=apacheparquet&logoColor=white" alt="Apache Parquet"/>
  <img src="https://img.shields.io/badge/pytest-60_passing-2ea44f?style=for-the-badge&logo=pytest&logoColor=white" alt="60 tests passing"/>
</p>

<p>
  <a href="#project-overview"><b>Overview</b></a> ·
  <a href="#system-architecture"><b>Architecture</b></a> ·
  <a href="#end-to-end-pipeline"><b>Pipeline</b></a> ·
  <a href="#database-architecture"><b>Data Model</b></a> ·
  <a href="#airflow-orchestration"><b>Airflow</b></a> ·
  <a href="#dbt-analytics-models"><b>dbt</b></a> ·
  <a href="#power-bi-report"><b>Power BI</b></a> ·
  <a href="#installation-and-setup"><b>Setup</b></a> ·
  <a href="#testing-and-data-quality"><b>Quality</b></a>
</p>

</div>

> **Project boundary.** The repository starts at the **Bronze** schema in PostgreSQL. It does **not** ship the raw source dataset, a Bronze ingestion job, or credentials. Everything after Bronze is reproducible from the code and SQL in this repository.

---

## At a Glance

| Dimension | Verified implementation |
|:--|:--|
| **Source** | 7 operational tables in PostgreSQL `bronze` |
| **Cleaned data** | **3,343,644 rows** across 7 Parquet files (~195 MB) |
| **Silver** | 7 typed, deduplicated tables; incremental append by `MAX(primary key)` |
| **Gold** | **3 fact tables + 6 conformed dimensions + 1 analytics view** |
| **Analytics** | **10 dbt models**, all materialized as views |
| **BI** | **3-page Power BI template**, 28 visuals, 19 DAX measures |
| **ML** | 4-model churn benchmark; best committed ROC-AUC **0.585** |
| **Orchestration** | Airflow DAG `depi_notebooks_to_silver`, daily at 02:00 Africa/Cairo |
| **Quality** | **60 pytest tests**; 7/7 primary-key and 9/9 foreign-key checks pass |
| **Stack** | Python 3.13 · PostgreSQL · Parquet · Airflow · dbt · Power BI · scikit-learn |

<sub>Counts come from the committed Parquet snapshot, the validation CSV reports, the dbt manifest, the Power BI template, and the test suite. “3.34M” refers to the seven cleaned source tables; the Gold view adds 79,894 derived customer-activity rows.</sub>

---

<a id="project-overview"></a>
## 🧭 Project Overview

This is an end-to-end **e-commerce analytics warehouse** built for the Digital Egypt Pioneers Initiative (DEPI). Raw operational data is extracted from PostgreSQL, cleaned and validated in notebooks, exported to Parquet, loaded incrementally into a Silver schema, modeled into a Gold galaxy schema, and served through dbt, Power BI, and a churn-prediction notebook.

The design goal is not “move data from A to B.” It is to make every downstream number **traceable to a defined layer, a known grain, and a repeatable command**.

### What is implemented

- **Extraction** from seven `bronze` tables through a small, reusable SQLAlchemy loader.
- **Cleaning** in seven notebooks that profile, type-cast, normalize, and export Parquet.
- **Validation** in a dedicated notebook that writes schema, primary-key, foreign-key, and missing-value reports.
- **Incremental Silver loading** with per-table transactions, primary-key deduplication, and high-water-mark filtering.
- **Dimensional modeling** in SQL: three facts, six conformed dimensions, unknown members, and an activity view.
- **Analytics engineering** with ten dbt views over the Gold schema.
- **Business intelligence** through a documented three-page Power BI template.
- **Machine learning** on warehouse features with an explicit leakage cutoff and model comparison.
- **Orchestration** of the notebook → Parquet → Silver path with Airflow.
- **Automated tests** for the cleaning library, connection factory, Bronze reader, and Silver loader.

### What is intentionally not claimed

- There is **no Bronze ingestion script** and no raw data in the repository.
- The validation notebook **reports** issues; it does not fail the pipeline. Quality gates are on the roadmap.
- The Airflow DAG does **not** yet run validation, the Gold rebuild, dbt, Power BI refresh, or ML.
- The Power BI artifact is a **`.pbit` template**, not a `.pbix` with embedded data or a screenshot.
- dbt has **no tests, sources, or snapshots** in the current project.

These boundaries matter: they separate what the repository proves from what it merely proposes.

### Objectives

1. Turn normalized operational tables into a trustworthy analytical model.
2. Make the cleaning and loading process repeatable, inspectable, and testable.
3. Preserve meaning in nulls instead of hiding it with blanket imputation.
4. Model sales, inventory, and clickstream as separate fact processes sharing conformed dimensions.
5. Expose business concepts through dbt views rather than ad-hoc joins.
6. Produce a BI layer and an ML baseline that are honest about their limitations.

---

<a id="business-problem"></a>
## 💼 Business Problem

An e-commerce business accumulates data in separate operational tables: customers, orders, line items, products, inventory units, distribution centers, and website events. Each table has its own grain, its own null semantics, and its own quirks. Answering a simple executive question — *“Which categories drive profitable revenue, and which customers are disappearing?”* — requires joining half a dozen tables correctly and deciding which order statuses count.

That is where most reporting breaks down: every analyst rebuilds the same joins, applies a different filter, and produces a different number.

This project creates a **single modeled warehouse** where:

- Revenue, cost, and profit have one definition in `gold.fact_sales`.
- Customers, products, dates, locations, and event contexts have conformed dimensions.
- Inventory and clickstream stay at their true grain instead of being forced into a sales table.
- Analysts query named business concepts such as `vw_monthly_sales` and `vw_customer_segments`.
- Churn features are built from the same trusted model, with a strict time cutoff.

### Questions the warehouse is designed to answer

| Stakeholder question | Where it is answered |
|:--|:--|
| How are revenue, profit, and margin trending by month? | `gold.vw_monthly_sales` |
| Which categories, brands, and products perform best? | `gold.vw_category_performance`, `vw_brand_performance`, `vw_product_performance` |
| Who are the new, returning, loyal, and churned customers? | `gold.vw_customer_segments` |
| Which age groups drive revenue? | `gold.vw_age_group_revenue` |
| Where are customers and revenue concentrated? | `gold.vw_sales_by_location` |
| What is selling through, and what is sitting in stock? | `gold.vw_inventory_status` |
| How long does shipping and delivery take? | `gold.vw_orders` |
| How do visitors move through the funnel? | `gold.fact_events` + Power BI funnel |
| Which customers are likely to remain active? | `notebooks/customer_churn_prediction.ipynb` |

---

<a id="key-features"></a>
## ✨ Key Features

- **Medallion architecture with real boundaries** — raw Bronze, typed Silver, modeled Gold; each layer has a different storage and contract.
- **Reusable cleaning library** — `src/depi_project/cleaning/check.py` provides dataframe guards, type selectors, null/duplicate profiling, and numeric/categorical validity checks.
- **Incremental Silver loading** — each table has a natural key; the loader reads `MAX(key)`, filters newer rows, deduplicates, sorts, and appends in 10,000-row chunks inside a transaction.
- **Galaxy schema, not a single wide table** — sales, inventory, and events have different grains and share six conformed dimensions.
- **Unknown-member handling** — `dim_date`, `dim_location`, `dim_user`, and `dim_product` include deliberate unknown rows so facts never break on missing references.
- **Validation as an artifact** — four CSV reports capture schema, primary-key, foreign-key, and missing-value evidence.
- **Ten dbt views** — business-facing SQL for revenue, customers, products, brands, geography, inventory, and orders.
- **Three-page Power BI report** — sales overview, customer churn, and website funnel, backed by 19 DAX measures.
- **Leakage-safe ML benchmark** — features stop at `2021-06-08`; the target describes the following 365 days.
- **Airflow orchestration** — seven notebook tasks fan in to a Parquet check and a Silver load.
- **60 automated tests** — fast unit tests with mocks and temporary Parquet files, no live database required.

---

<a id="technology-stack"></a>
## 🛠️ Technology Stack

| Layer | Technology | Role in this project |
|:--|:--|:--|
| **Language** | Python 3.13 | ETL, validation, ML, orchestration callables |
| **Source & warehouse** | PostgreSQL | `bronze`, `silver`, and `gold` schemas |
| **DB access** | SQLAlchemy 2.1 · psycopg2 2.9 | Cached engine, transactions, typed SQL execution |
| **Data processing** | pandas 3.1 · NumPy | Cleaning, profiling, feature engineering |
| **Storage format** | Apache Parquet · PyArrow 26 | Columnar hand-off between notebooks and the loader |
| **Orchestration** | Apache Airflow 2.10.5 · LocalExecutor · Papermill | Headless notebook execution and Silver loading |
| **Transformations** | SQL + dbt Core 1.12 · dbt-postgres | Galaxy schema and ten analytics views |
| **BI** | Power BI Desktop · DAX | Three-page report template |
| **ML** | scikit-learn 1.9 · XGBoost 3.4 | Churn benchmark and diagnostics |
| **Visualization** | Matplotlib · Seaborn | EDA and model evaluation figures |
| **Testing** | pytest 9.2 | 60 unit tests |
| **Packaging** | uv · `pyproject.toml` | Reproducible Python environment |

<sub>The Airflow image deliberately pins `numpy==1.26.4`, `pandas==2.1.4`, and `pyarrow==19.0.0` for compatibility with the Airflow 2.10.5 base image. The local `uv` environment uses the newer versions declared in `pyproject.toml`.</sub>

---

<a id="system-architecture"></a>
## 🏛️ System Architecture

<p align="center">
  <img src="docs/images/architecture.svg" alt="Platform architecture: Bronze source, Python/Parquet cleaning, Silver warehouse, Gold galaxy schema, and serving layer, with the Airflow boundary highlighted" width="100%"/>
</p>

### Components

| Component | Responsibility | Key artifact |
|:--|:--|:--|
| **Bronze** | System of record for raw operational tables | PostgreSQL `bronze` schema |
| **Cleaning notebooks** | Profile, cast, normalize, and export each table | `notebooks/*.ipynb`, `cleaned_data/*.parquet` |
| **Validation** | Audit schema, keys, relationships, and nulls | `validation/01_schema_validation.ipynb`, `validation/reports/*.csv` |
| **Silver loader** | Incrementally append new rows with deduplication | `src/depi_project/etl/silver/load_script.py` |
| **Gold SQL** | Build dimensions, facts, and the activity view | `sql/gold/galaxy_schema_etl.sql` |
| **dbt project** | Publish ten business-facing views | `depi_dbt/depi_analytics_new/models/*.sql` |
| **Power BI** | Three-page analytical report | `powerbi/customer_churn_depi.pbit` |
| **ML notebook** | Churn feature extraction, training, evaluation | `notebooks/customer_churn_prediction.ipynb` |
| **Airflow** | Orchestrate notebook → Parquet → Silver | `airflow/dags/depi_etl_dag.py` |

### The orchestration boundary

The architecture diagram highlights an important distinction: **Airflow currently orchestrates cleaning and Silver loading only**. The Gold rebuild, dbt run, Power BI refresh, and ML training are explicit downstream steps. They are documented and reproducible, but they are not yet DAG tasks.

---

<a id="end-to-end-pipeline"></a>
## 🔄 End-to-End Data Pipeline

```mermaid
flowchart LR
    A["PostgreSQL<br/>bronze · 7 tables"] --> B["7 cleaning<br/>notebooks"]
    B --> C["Parquet<br/>3,343,644 rows"]
    C --> D["Validation<br/>4 CSV reports"]
    C --> E["Silver loader<br/>MAX(pk) append"]
    E --> F["Gold galaxy<br/>3 facts · 6 dims"]
    F --> G["10 dbt<br/>views"]
    G --> H["Power BI<br/>3 pages"]
    F --> I["ML notebook<br/>4 models"]
```

### Stage-by-stage

| # | Stage | Input | Output | Implemented by |
|--:|:--|:--|:--|:--|
| 1 | **Extract** | `bronze` tables | pandas DataFrames | `load_table()` in `src/depi_project/etl/bronze/loader.py` |
| 2 | **Clean** | Raw DataFrames | `cleaned_data/*.parquet` | Seven notebooks in `notebooks/` |
| 3 | **Validate** | Cleaned Parquet | `validation/reports/*.csv` | `validation/01_schema_validation.ipynb` |
| 4 | **Load Silver** | Parquet files | Typed, deduplicated `silver` tables | `python -m depi_project.etl.silver.load_script` |
| 5 | **Model Gold** | `silver` tables | 3 facts, 6 dimensions, 1 view | `sql/gold/galaxy_schema_etl.sql` |
| 6 | **Publish marts** | `gold` tables | 10 dbt views | `dbt run` |
| 7 | **Serve** | Gold + Parquet | BI pages, churn benchmark | Power BI template, ML notebook |

### Expected checkpoints

| Object | Expected rows | Verified in |
|:--|------:|:--|
| `silver.events` | 2,420,738 | live warehouse |
| `gold.fact_events` | 2,420,738 | SQL sanity check |
| `gold.fact_inventory` | 487,901 | SQL sanity check |
| `gold.fact_sales` | 180,952 | SQL sanity check |
| `gold.dim_user` | 100,001 | 100,000 users + Guest |
| `gold.dim_product` | 29,121 | 29,120 products + Unknown |
| `gold.vw_customer_activity` | 79,894 | SQL sanity check |

> **Gold is a full rebuild.** `galaxy_schema_etl.sql` begins with `DROP SCHEMA IF EXISTS gold CASCADE`. It is deterministic and reproducible, but it is not an incremental merge. Do not run it against a warehouse you cannot recreate.

---

<a id="data-sources"></a>
## 🗃️ Data Sources and Dataset Description

The source is an e-commerce operational dataset exposed as seven tables in PostgreSQL’s `bronze` schema. The cleaned snapshot covers orders from **12 January 2019 to 8 June 2022**. The repository does not include raw data files or an ingestion job for Bronze.

| Table | Rows | Columns | Grain | Key columns |
|:--|------:|------:|:--|:--|
| `events` | 2,420,738 | 14 | One website event | `id`, `session_id`, `user_id`, `event_type` |
| `inventory_items` | 487,901 | 12 | One physical inventory unit | `id`, `product_id`, `sold_at`, `cost` |
| `order_items` | 180,952 | 7 | One line item in an order | `id`, `order_id`, `product_id`, `sale_price` |
| `orders` | 124,923 | 8 | One order | `order_id`, `user_id`, `status`, lifecycle timestamps |
| `users` | 100,000 | 12 | One registered customer | `id`, `age`, `gender`, `traffic_source` |
| `products` | 29,120 | 8 | One product | `id`, `brand`, `category`, `cost`, `retail_price` |
| `distribution_centers` | 10 | 2 | One fulfillment center | `id`, `name` |
| **Total** | **3,343,644** | | | |

### What the data contains

- **Customers** with age, gender, city/state/country, postal code, and acquisition source.
- **Orders** with status (`Shipped`, `Complete`, `Processing`, `Cancelled`, `Returned`) and created/shipped/delivered/returned timestamps.
- **Line items** with sale price and links to product and inventory unit.
- **Products** with brand, category, department, cost, retail price, and distribution center.
- **Inventory units** with acquisition cost and sold timestamp.
- **Website events** with event type, browser, traffic source, URI, session, sequence number, and optional user ID.

### Nulls are part of the meaning

The validation report documents five columns with missing values. They are not all defects:

- `events.user_id` is **46.43% null** — these are guest sessions, explicitly labeled `user_type = 'guest'` during cleaning.
- `orders.returned_at` is **89.94% null** — most orders are never returned.
- `orders.delivered_at` is **65.10% null** and `orders.shipped_at` is **34.96% null** — the order is still in an earlier lifecycle state.
- `inventory_items.sold_at` is **62.91% null** — the unit has not been sold; `is_sold = 0` captures that.

> **Additional DDL.** `sql/silver/create/schema.sql` also defines `customer_reviews` and a legacy `customer_activity` table. Neither is loaded by the current Python loader, and neither exists in the live Silver schema. Customer activity is computed in Gold as `gold.vw_customer_activity`.

---

<a id="database-architecture"></a>
## 🗄️ Database Architecture

<p align="center">
  <img src="docs/images/galaxy_schema.svg" alt="Gold galaxy schema: fact_sales, fact_inventory, and fact_events sharing six conformed dimensions" width="100%"/>
</p>

### Schema map

| Schema | Objects | Created by | Notes |
|:--|:--|:--|:--|
| `bronze` | 7 tables | External source load | Assumed prerequisite |
| `silver` | 7 tables | Silver loader (`to_sql`) | Optional typed DDL in `sql/silver/create/schema.sql` |
| `gold` | 3 facts, 6 dimensions, 1 view | `galaxy_schema_etl.sql` | Full rebuild |
| `gold` (dbt) | 10 views | `dbt run` | Target schema configured in the dbt profile |

### Fact tables — what happened

| Fact | Grain | Measures | Rows |
|:--|:--|:--|------:|
| `gold.fact_sales` | One order item | `sale_price`, `cost`, `profit` | 180,952 |
| `gold.fact_inventory` | One inventory unit | `cost`, `available`, `is_sold` | 487,901 |
| `gold.fact_events` | One website event | `event_ts`, `sequence_number` | 2,420,738 |

### Dimension tables — the who, what, where, when

| Dimension | Business meaning | Notable attributes |
|:--|:--|:--|
| `gold.dim_date` | Calendar spine | day, month, quarter, year, weekday |
| `gold.dim_user` | Customer profile | age group, gender, acquisition source, location key |
| `gold.dim_product` | Product catalog | brand, category, department, retail price, cost |
| `gold.dim_location` | Geography | city, state, country, postal code |
| `gold.dim_distribution_center` | Fulfillment center | center name |
| `gold.dim_event_profile` | Event context | event type × browser × traffic source |

### Modeling decisions

- **Galaxy over a single star.** Sales, inventory, and events are different business processes with different grains. They share dimensions without being forced into one fact table.
- **Surrogate keys.** Facts join dimensions on integer keys (`user_key`, `product_key`, `date_key`, `location_key`, `dc_key`, `event_profile_key`), not business IDs.
- **Degenerate dimensions.** `order_id`, `inventory_item_id`, and `session_id` stay on the fact where they belong.
- **Unknown members where they are needed.** `dim_date`, `dim_location`, `dim_user`, and `dim_product` include `-1` rows. `dim_distribution_center` and `dim_event_profile` do not; the fact inserts use inner joins against them, so an unmatched inventory unit or event is excluded rather than keyed to a fake member.
- **Derived profit.** `profit = sale_price − COALESCE(inventory_unit_cost, product_cost)`. The actual inventory unit cost is preferred; the product catalog cost is the fallback.
- **One activity view.** `gold.vw_customer_activity` aggregates first/last order dates, recency, and an `is_active` flag per customer at the fixed reference date `2022-06-08`.

### Why the date keys are integers

`dim_date.date_key` is `YYYYMMDD` (for example, `20220608`). It is compact, human-readable, and inexpensive to join. Unknown or missing lifecycle dates map to `-1`. The calendar is generated from the minimum and maximum dates present across users, orders, inventory, and events — not a hard-coded range.

---

<a id="medallion-layers"></a>
## 🥉🥈🥇 Medallion Layers

<p align="center">
  <img src="docs/images/medallion.svg" alt="Medallion architecture: Bronze raw source, Silver typed and deduplicated, Gold modeled galaxy schema" width="100%"/>
</p>

| Layer | Storage | Objects | Scale | Guarantee | Implemented by |
|:--|:--|:--|:--|:--|:--|
| 🥉 **Bronze** | PostgreSQL `bronze` | 7 source tables | 3,343,644 rows | Raw, untouched operational data | External prerequisite |
| 🥈 **Silver** | PostgreSQL `silver` | 7 loaded tables | 3,343,644 rows | Typed, deduplicated, analysis-safe | `load_script.py` |
| 🥇 **Gold** | PostgreSQL `gold` | 3 facts + 6 dims + 1 view | 3,089,591 fact rows | Conformed keys, query-ready model | `galaxy_schema_etl.sql` |
| 📊 **Serving** | PostgreSQL views + BI/ML | 10 dbt views, 3 BI pages, 4 models | — | Business concepts, not raw joins | dbt, Power BI, scikit-learn |

### The layer contract

1. **Bronze is immutable in this repository.** Nothing writes back to it.
2. **Silver is the first reusable dataset.** IDs are strings, dates are timestamps, duplicates are removed by primary key, and rows are appended only after the current maximum key.
3. **Gold is the only layer consumers should query.** It owns the dimensional model, conformed keys, and business measures.
4. **dbt does not re-clean data.** It publishes views over `gold.*`; the warehouse remains the source of truth.

> `customer_activity.parquet` is generated by `notebooks/user_info.ipynb` for the Power BI report and is not part of the seven-table Silver load. In the warehouse, customer activity is derived in Gold.

---

<a id="cleaning--transformation"></a>
## 🧹 Data Cleaning and Transformation

Each source table has a dedicated notebook. The notebooks are intentionally narrative: they profile the data, show decisions, and export a stable Parquet contract.

| Notebook | Transformations | Output |
|:--|:--|:--|
| `distribution_centers.ipynb` | Cast `id` to string; drop `latitude`, `longitude`, `_ingested_at` | `distribution_centers.parquet` |
| `users.ipynb` | Cast `id`; build `full_name` from first + last name; drop names, coordinates, `_ingested_at` | `users.parquet` |
| `products.ipynb` | Cast IDs; fill missing `name`/`brand` with `Unknown`; drop `sku`, `_ingested_at`; round prices to 2 decimals | `products.parquet` |
| `inventory_items.ipynb` | Cast IDs; drop `product_sku`, `_ingested_at`; round cost/retail price; replace empty strings with `N/A`; derive `available` per product | `inventory_items.parquet` |
| `orders.ipynb` | Cast IDs; drop `gender`, `_ingested_at`; check date ordering; retain lifecycle timestamps | `orders.parquet` |
| `order_items.ipynb` | Cast IDs; drop `_ingested_at`; round `sale_price`; check date ordering; drop duplicated date columns because `orders` owns them | `order_items.parquet` |
| `events.ipynb` | Cast IDs; derive `user_type` (`registered` vs `guest`); drop `_ingested_at` | `events.parquet` |
| `user_info.ipynb` | Aggregate first/last order date and days since last order per customer | `customer_activity.parquet` (auxiliary) |

### Cross-cutting rules

- **Types before semantics.** IDs become strings; prices are rounded; date columns stay timestamps so the Gold layer can build date keys.
- **Nulls are not blanket-filled.** Guest events, unreturned orders, and unsold inventory remain null and are interpreted in context.
- **Duplicates are profiled, then removed at load.** The notebooks report duplicates; the Silver loader drops duplicate primary keys with `keep="last"`.
- **Date-order checks are diagnostics.** The orders and order-items notebooks count violations (`created > shipped`, `shipped > delivered`, `delivered > returned`) but do not rewrite dates. The output is evidence, not silent correction.
- **Auxiliary output is not loaded.** `temp.parquet` contains a 26-row product subset for inspection and is intentionally excluded from `TABLES` in the loader.

### Reusable validation toolkit

`src/depi_project/cleaning/check.py` exposes small, composable checks:

```python
from depi_project.cleaning.check import (
    check_dataframe, numerical_data, categorical_data,
    check_missing_values, check_duplicates, check_data_type,
    numeric_validity_checks, categorical_validity_checks,
    validate_dataframe,
)

validate_dataframe(df)                         # full profile
numeric_validity_checks(df, ["sale_price"])    # positivity constraints
```

The functions raise `TypeError` for non-DataFrames and print structured reports. They are covered by 39 unit tests.

---

<a id="airflow-orchestration"></a>
## 🌬️ Apache Airflow Orchestration

<p align="center">
  <img src="docs/images/airflow_dag.svg" alt="Airflow DAG: seven notebook tasks fan in to check_parquet_files, then load_silver" width="100%"/>
</p>

### DAG configuration

| Setting | Value |
|:--|:--|
| **DAG ID** | `depi_notebooks_to_silver` |
| **Location** | `airflow/dags/depi_etl_dag.py` |
| **Schedule** | `0 2 * * *` (daily at 02:00) |
| **Timezone** | `Africa/Cairo` |
| **Start date** | `2026-11-01` |
| **Catch-up** | Disabled |
| **Executor** | `LocalExecutor` |
| **Max active tasks** | 3 |
| **Retries** | 1, with a 2-minute delay |
| **Tags** | `depi`, `etl` |

### Tasks and dependencies

```text
run_users ─┐
run_products ─┤
run_distribution_centers ─┤
run_inventory_items ─┼──> check_parquet_files ──> load_silver
run_orders ─┤
run_order_items ─┤
run_events ─┘
```

Each notebook is executed with **Papermill** against `/opt/airflow/project/notebooks`; executed copies are written to `notebooks/runs/{ds}/`. The check task fails if any of the seven expected Parquet files is missing or empty. The load task invokes `main()` from the Silver loader.

### What the DAG does not do

The DAG stops at Silver. It does **not** run `user_info.ipynb`, validation, the Gold SQL rebuild, dbt, Power BI refresh, or ML training. This is deliberate scope, not an implied workflow. Extending it is a roadmap item.

### Running Airflow locally

The Docker Compose stack builds an Airflow 2.10.5 image with the pinned notebook dependencies. The base compose file sets `DB_HOST=host.docker.internal` and mounts the repository at `/opt/airflow/project`.

The base environment block does not forward the other `DB_*` variables. A ready-to-use override is included:

```bash
# From the repository root
cp docs/airflow-compose.override.example.yml airflow/docker-compose.override.yaml
cd airflow
docker compose up -d --build
```

The override forwards the root `.env` into the webserver, scheduler, and init containers. Open **http://localhost:8080**. The compose defaults create a local `airflow` user; change the default credentials for anything beyond local development.

> The DAG is paused at creation (`DAGS_ARE_PAUSED_AT_CREATION=true`). Unpause it in the UI or trigger it manually after the first run.

---

<a id="dbt-analytics-models"></a>
## 📈 dbt Analytics Models

<p align="center">
  <img src="docs/images/dbt_lineage.svg" alt="dbt lineage: ten views over the gold schema, with the customer activity chain highlighted" width="100%"/>
</p>

The dbt project lives in `depi_dbt/depi_analytics_new`. All ten models are materialized as **views** (`+materialized: view`), and the live warehouse keeps them in the `gold` schema.

| Model | Business question | Dependencies |
|:--|:--|:--|
| `vw_monthly_sales` | Revenue, profit, margin, AOV, and orders by month | `gold.fact_sales`, `gold.dim_date` |
| `vw_orders` | Order-level view with ship/deliver lead times and returns | `gold.fact_sales`, `gold.dim_user`, `gold.dim_date` |
| `vw_customer_activity` | First/last order, recency, and active flag per customer | `gold.fact_sales`, `gold.dim_user`, `gold.dim_date` |
| `vw_customer_segments` | New / Returning / Loyal / Churned segmentation | `ref('vw_customer_activity')`, `gold.dim_user` |
| `vw_age_group_revenue` | Revenue share by age group | `ref('vw_customer_segments')`, `ref('vw_orders')` |
| `vw_category_performance` | Revenue, margin, and return rate by category | `gold.fact_sales`, `gold.dim_product` |
| `vw_product_performance` | Product-level revenue, profit, and returns | `gold.fact_sales`, `gold.dim_product` |
| `vw_brand_performance` | Brand-level revenue and margin | `gold.fact_sales`, `gold.dim_product` |
| `vw_sales_by_location` | Geographic revenue and customer distribution | `gold.fact_sales`, `gold.dim_user`, `gold.dim_location` |
| `vw_inventory_status` | Sell-through and in-stock cost by center/category | `gold.fact_inventory`, `gold.dim_distribution_center`, `gold.dim_product` |

### Dependency style

Most models reference `gold.*` directly. Only `vw_customer_segments` and `vw_age_group_revenue` use dbt `ref()` dependencies. That is visible in the lineage diagram as dashed versus solid arrows.

### Important semantic note

The dbt marts aggregate **all** `gold.fact_sales` rows. They do not filter `Cancelled` or `Returned` statuses. Power BI applies its own Revenue measure filter (`NOT status IN ("Cancelled", "Returned")`). If you compare a dbt revenue total to a Power BI card, expect the difference to come from that status policy.

### Running dbt

dbt is not pinned in `pyproject.toml`. Install it separately, then point it at the warehouse with the example profile:

```bash
uv tool install dbt-postgres
cp docs/dbt-profiles.example.yml ~/.dbt/profiles.yml
# Edit ~/.dbt/profiles.yml if your host/port differ.

set -a && source .env && set +a
cd depi_dbt/depi_analytics_new
dbt debug
dbt run
dbt docs generate && dbt docs serve
```

`docs/dbt-profiles.example.yml` uses `env_var()` for credentials and sets `schema: gold`, matching the live warehouse. The profile itself is not committed.

> The project has no `sources.yml`, dbt tests, snapshots, seeds, or macros. `dbt test` currently has nothing to run. Tests and source freshness are roadmap items.

---

<a id="power-bi-report"></a>
## 📊 Power BI Report

<p align="center">
  <img src="docs/images/powerbi_report_map.svg" alt="Power BI report map: Sales Overview, Customer Churn, and Website Funnel pages" width="100%"/>
</p>

The report is shipped as **`powerbi/customer_churn_depi.pbit`**, a Power BI template. The full build documentation and DAX appendix are in **`powerbi/Customer_Churn_PowerBI_Documentation.docx`**.

| Page | Visuals | Focus |
|:--|------:|:--|
| **Sales Overview** | 11 | Revenue, orders, AOV, top brands/categories/products/customers, order status |
| **Customer Churn** | 13 | Recency groups, churn by source/age/signup year, new users, delivery, quarterly revenue |
| **Website Funnel** | 4 | Event funnel, traffic sources, monthly visits, conversion rate |

### Report model

- **8 cleaned Parquet tables**: `events`, `distribution_centers`, `inventory_items`, `customer_activity`, `order_items`, `orders`, `products`, `users`.
- **Date table**: 1 January 2019 – 31 December 2022, with year, month, quarter, and year-month columns.
- **Key Measures table**: **19 DAX measures**, including Revenue, Orders, AOV, Profit, Margin %, Churn Rate, Repeat Customer Rate, Never-Ordered %, Sessions, Conversion Rate, and delivery-day measures.
- **Relationships**: `order_items` is the sales fact; `orders`, `users`, `products`, `inventory_items`, and `distribution_centers` form the surrounding model. The `inventory_items → products` relationship is inactive to avoid two paths; `users → Date` is inactive and switched on with `USERELATIONSHIP` when needed.

### Verified headline metrics

| Metric | Value |
|:--|:--|
| Total orders | **124,923** |
| Buyers with at least one order | **79,894** |
| Churn rate (last order > 90 days before 8 June 2022) | **66.27%** |
| Repeat customer rate (2+ orders) | **37.5%** |
| Registered users who never ordered | **20.11%** |
| At-risk customers (last order 31–90 days ago) | **13,526** |
| Website conversion rate (sessions with a purchase) | **26.57%** |
| Average delivery time (date difference) | **3.9 days** (0–8) |

### Opening and refreshing the report

1. Run `notebooks/user_info.ipynb` to create `cleaned_data/customer_activity.parquet` if it is not already present.
2. Confirm all eight Parquet files exist in `cleaned_data/`.
3. Open `customer_churn_depi.pbit` in Power BI Desktop.
4. In **Transform data → Data source settings**, replace the template’s hard-coded Windows folder with your local `cleaned_data` folder.
5. Refresh the report.

> The repository contains a **template**, not a `.pbix` with embedded data. The accompanying documentation refers to a `.pbix`; the committed file is `customer_churn_depi.pbit`. The report reads the cleaned Parquet exports (the same files loaded into Silver), not the Gold schema. There are no committed dashboard screenshots; the image above is a structure map, not a screenshot.

---

<a id="project-directory-structure"></a>
## 🗂️ Project Directory Structure

```text
depi-project/
│
├── airflow/                         # Optional orchestration stack
│   ├── dags/depi_etl_dag.py         # 7 notebooks -> check -> Silver
│   ├── docker-compose.yaml          # Airflow 2.10.5, LocalExecutor
│   ├── Dockerfile                   # Pinned notebook dependencies
│   └── config/, plugins/, logs/
│
├── depi_dbt/depi_analytics_new/     # dbt project
│   ├── dbt_project.yml              # name, profile, view materialization
│   └── models/*.sql                 # 10 analytics views
│
├── docs/
│   ├── PROJECT_GUIDE.md             # Friendly walkthrough
│   ├── dbt-profiles.example.yml     # Profile template (schema: gold)
│   ├── airflow-compose.override.example.yml
│   └── images/                      # README diagrams (SVG)
│
├── notebooks/
│   ├── distribution_centers.ipynb
│   ├── users.ipynb
│   ├── products.ipynb
│   ├── inventory_items.ipynb
│   ├── orders.ipynb
│   ├── order_items.ipynb
│   ├── events.ipynb
│   ├── user_info.ipynb              # customer_activity.parquet
│   └── customer_churn_prediction.ipynb
│
├── powerbi/
│   ├── customer_churn_depi.pbit     # 3-page report template
│   └── Customer_Churn_PowerBI_Documentation.docx
│
├── reports/                         # Committed EDA / ML figures (PNG)
│
├── sql/
│   ├── silver/create/schema.sql     # Reference DDL (9 tables; 7 loaded)
│   └── gold/
│       ├── galaxy_schema_etl.sql    # Dimensions, facts, view, checks
│       └── galaxy_schema.svg        # Original schema diagram
│
├── src/depi_project/
│   ├── cleaning/check.py            # Validation helpers
│   ├── dbconnection/connection.py   # Cached SQLAlchemy engine
│   └── etl/
│       ├── bronze/loader.py         # Schema-qualified reader
│       └── silver/load_script.py    # Incremental Parquet -> Silver
│
├── tests/                           # 60 pytest tests
├── validation/
│   ├── 01_schema_validation.ipynb
│   └── reports/                     # 4 committed CSV audit reports
│
├── cleaned_data/                    # Generated Parquet (gitignored)
├── .env.example
├── pyproject.toml
├── uv.lock
└── README.md
```

---

<a id="installation-and-setup"></a>
## 🚀 Installation and Setup

### Prerequisites

| Requirement | Why |
|:--|:--|
| **Python 3.13+** | Declared in `pyproject.toml` |
| **[uv](https://docs.astral.sh/uv/)** | Installs the project and locked dependencies |
| **PostgreSQL** | Must contain the `bronze` schema; hosts Silver and Gold |
| **Jupyter** | Runs the cleaning and validation notebooks (installed via the project) |
| **dbt-postgres** *(optional)* | Builds the ten analytics views |
| **Docker + Compose** *(optional)* | Runs the Airflow stack |
| **Power BI Desktop** *(optional, Windows)* | Opens and refreshes the `.pbit` report |

### 1 · Clone and install

```bash
git clone https://github.com/amretman77/depi-project.git
cd depi-project

uv sync
mkdir -p cleaned_data
```

`cleaned_data/` is gitignored, so a fresh clone does not contain it. The notebooks and Power BI refresh expect the directory to exist.

### 2 · Configure the database connection

```bash
cp .env.example .env
```

Edit `.env`:

```env
DB_HOST=localhost
DB_PORT=5432
DB_NAME=depi_db
DB_USER=your_username
DB_PASSWORD=your_password
```

Verify the connection:

```bash
uv run python -m depi_project.dbconnection.connection
# Connected: 1
```

### 3 · Prepare the warehouse

The repo assumes the `bronze` schema is already populated. It does not include a Bronze loader, and it does not contain the source rows.

- **Silver**: created automatically by the loader (`CREATE SCHEMA IF NOT EXISTS silver`, then `to_sql`).
- **Gold**: created by `sql/gold/galaxy_schema_etl.sql`.
- **Optional typed Silver DDL**: `sql/silver/create/schema.sql` can pre-create typed tables. It also defines `customer_reviews` and a legacy `customer_activity` table that the current loader does not populate.

```bash
# Optional: pre-create the Silver tables with explicit PostgreSQL types
set -a && source .env && set +a
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
     -f sql/silver/create/schema.sql
```

### 4 · Optional services

- **dbt**: install `dbt-postgres` and copy `docs/dbt-profiles.example.yml` to `~/.dbt/profiles.yml`.
- **Airflow**: copy `docs/airflow-compose.override.example.yml` to `airflow/docker-compose.override.yaml`.
- **Power BI**: no installation in the repo; open the `.pbit` in Power BI Desktop.

---

<a id="environment-configuration"></a>
## ⚙️ Environment Configuration

### Python / ETL / Airflow

| Variable | Required | Example | Used by |
|:--|:--|:--|:--|
| `DB_HOST` | Yes | `localhost` | SQLAlchemy engine; Airflow override sets `host.docker.internal` |
| `DB_PORT` | Yes | `5432` | SQLAlchemy engine |
| `DB_NAME` | Yes | `depi_db` | SQLAlchemy engine |
| `DB_USER` | Yes | `your_username` | SQLAlchemy engine |
| `DB_PASSWORD` | Yes | `your_password` | SQLAlchemy engine |

`.env` is ignored by git; `.env.example` contains placeholders only. No credentials, tokens, or private hosts are committed.

### dbt

The dbt profile is separate from `.env`. The example profile reads `DB_*` through `env_var()` and sets `schema: gold`:

```bash
set -a && source .env && set +a
```

### Airflow

The base compose file sets `DB_HOST=host.docker.internal` so containers can reach a PostgreSQL instance on the Docker host. The override example forwards the remaining `DB_*` variables from the root `.env` via `env_file`.

### Power BI

The report has no environment file. Its Parquet source path is configured in **Data source settings** inside Power BI Desktop.

---

<a id="how-to-run"></a>
## ▶️ How to Run the Project

### Option A — Manual pipeline (recommended for first run)

#### Step 1 · Clean the source tables

```bash
uv run jupyter lab notebooks/
```

Run these seven notebooks, in any order (they all read from `bronze`):

1. `distribution_centers.ipynb`
2. `users.ipynb`
3. `products.ipynb`
4. `inventory_items.ipynb`
5. `orders.ipynb`
6. `order_items.ipynb`
7. `events.ipynb`

Then run `user_info.ipynb` to create `cleaned_data/customer_activity.parquet` for Power BI. Do **not** run `customer_churn_prediction.ipynb` yet; it needs the Gold layer.

#### Step 2 · Validate the cleaned files

```bash
uv run jupyter lab validation/01_schema_validation.ipynb
```

Expected output: four CSV reports in `validation/reports/`.

#### Step 3 · Load Silver incrementally

```bash
uv run python -m depi_project.etl.silver.load_script
```

The loader creates the `silver` schema, reads each Parquet file, deduplicates by primary key, filters rows after `MAX(pk)`, and appends in 10,000-row chunks. Re-running it against the same Parquet snapshot is safe.

#### Step 4 · Build the Gold galaxy schema

```bash
set -a && source .env && set +a
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
     -f sql/gold/galaxy_schema_etl.sql
```

> This drops and recreates `gold`. It is a full rebuild, not an incremental merge. The script ends with sanity-check queries comparing row counts to expected values.

#### Step 5 · Build the dbt views (optional)

```bash
set -a && source .env && set +a
cd depi_dbt/depi_analytics_new
dbt debug
dbt run
```

#### Step 6 · Verify

```bash
uv run pytest tests/ -v
# 60 passed
```

#### Step 7 · Serve

- Open `powerbi/customer_churn_depi.pbit`, update the Parquet folder, and refresh.
- Run `notebooks/customer_churn_prediction.ipynb` for the churn benchmark.

### Option B — Airflow

```bash
cp docs/airflow-compose.override.example.yml airflow/docker-compose.override.yaml
cd airflow
docker compose up -d --build
```

Open **http://localhost:8080**, unpause `depi_notebooks_to_silver`, and trigger a run. The DAG executes the seven cleaning notebooks, checks the Parquet outputs, and loads Silver. It does not run validation, Gold, dbt, Power BI, or ML.

### Execution checklist

| Checkpoint | Expected result |
|:--|:--|
| Connection | `Connected: 1` |
| Cleaning | 7 Parquet files in `cleaned_data/` |
| Validation | 4 CSV reports in `validation/reports/` |
| Silver | 7 tables; `silver.events` = 2,420,738 rows |
| Gold | 3 facts + 6 dimensions + `vw_customer_activity` |
| dbt | 10 views in the target schema |
| Tests | 60 passed |
| Power BI | 3 pages refresh successfully |

---

<a id="testing-and-data-quality"></a>
## 🧪 Testing and Data Quality

### Automated tests

```bash
uv run pytest tests/ -v
```

| Test module | Focus | Tests |
|:--|:--|------:|
| `test_cleaning.py` | Type guards, selectors, null/duplicate/validity checks | 39 |
| `test_silver_loader.py` | Incremental filtering, dedupe, ordering, schema creation, full load | 14 |
| `test_connection.py` | Engine configuration, defaults, caching, `pool_pre_ping` | 4 |
| `test_bronze_loader.py` | Schema-qualified source reads and empty-table behavior | 3 |
| **Total** | | **60** |

The Silver-loader tests use mocks and temporary Parquet files; **no live database is required**.

### Validation reports

<p align="center">
  <img src="docs/images/data_quality.svg" alt="Data quality scorecard: schema 6/7, primary keys 7/7, foreign keys 9/9, and top missing columns" width="100%"/>
</p>

| Check | Report | Result |
|:--|:--|:--|
| **Schema contract** | `schema_report.csv` | 6/7 tables match exactly* |
| **Primary keys** | `primary_key_report.csv` | 7/7 valid — 0 nulls, 0 duplicates |
| **Foreign keys** | `foreign_key_report.csv` | 9/9 relationships — 0 orphans |
| **Missing values** | `missing_values_report.csv` | 5 columns with missing values, documented |

<sub>*`inventory_items` intentionally adds the derived `available` column; that is the only schema mismatch.</sub>

### ML-specific validation

The churn notebook does more than train models:

- Asserts the extracted schema and one-row-per-customer grain.
- Cross-checks every aggregate against an independent item-grain query.
- Confirms the target matches `gold.vw_customer_activity` for every customer.
- Rejects near-deterministic leakage (`max |corr(feature, target)| < 0.95`).
- Uses IQR detection but caps at the 1st/99th percentiles rather than deleting customers.
- Runs stratified 80/20 holdout plus 5-fold cross-validation.
- Tunes thresholds on out-of-fold training predictions, never on the test set.
- Compares against a majority-class baseline.

### What is not tested

- No dbt tests, source freshness checks, or schema tests.
- No integration test that runs the full pipeline against PostgreSQL.
- The date-order checks in the orders notebooks print counts; they do not fail the run.
- Power BI measures are documented but not automatically tested.
- The Airflow DAG is not covered by an end-to-end test.

---

<a id="example-analytical-queries"></a>
## 🔎 Example Analytical Queries

<details>
<summary><b>💰 Monthly revenue, profit, and margin</b></summary>

```sql
SELECT
    dd.year,
    dd.month,
    dd.month_name,
    COUNT(DISTINCT fs.order_id) AS orders,
    SUM(fs.sale_price)          AS revenue,
    SUM(fs.profit)              AS profit,
    ROUND(SUM(fs.profit) / NULLIF(SUM(fs.sale_price), 0) * 100, 2) AS margin_pct
FROM gold.fact_sales fs
JOIN gold.dim_date dd ON dd.date_key = fs.order_date_key
GROUP BY dd.year, dd.month, dd.month_name
ORDER BY dd.year, dd.month;
```
</details>

<details>
<summary><b>🏷️ Category performance with return rate</b></summary>

```sql
SELECT
    dp.department,
    dp.category,
    COUNT(*) AS items_sold,
    SUM(fs.sale_price) AS revenue,
    SUM(fs.profit)     AS profit,
    ROUND(SUM(fs.profit) / NULLIF(SUM(fs.sale_price), 0) * 100, 2) AS margin_pct,
    ROUND(
        COUNT(*) FILTER (WHERE fs.returned_date_key > 0)::numeric
        / NULLIF(COUNT(*), 0) * 100, 2
    ) AS return_rate_pct
FROM gold.fact_sales fs
JOIN gold.dim_product dp ON dp.product_key = fs.product_key
GROUP BY dp.department, dp.category
ORDER BY revenue DESC;
```
</details>

<details>
<summary><b>🧑‍🤝‍🧑 Customer segments (after <code>dbt run</code>)</b></summary>

```sql
SELECT
    segment,
    COUNT(*)        AS customers,
    SUM(orders)     AS total_orders,
    SUM(revenue)    AS total_revenue,
    SUM(profit)     AS total_profit
FROM gold.vw_customer_segments
GROUP BY segment
ORDER BY total_revenue DESC;
```
</details>

<details>
<summary><b>🔀 Website funnel and conversion</b></summary>

```sql
WITH sessions AS (
    SELECT
        fe.session_id,
        BOOL_OR(ep.event_type = 'purchase') AS purchased
    FROM gold.fact_events fe
    JOIN gold.dim_event_profile ep
      ON ep.event_profile_key = fe.event_profile_key
    GROUP BY fe.session_id
)
SELECT
    COUNT(*) AS sessions,
    COUNT(*) FILTER (WHERE purchased) AS purchasing_sessions,
    ROUND(
        COUNT(*) FILTER (WHERE purchased)::numeric
        / NULLIF(COUNT(*), 0) * 100, 2
    ) AS conversion_pct
FROM sessions;
```
</details>

<details>
<summary><b>🏬 Inventory sell-through by distribution center</b></summary>

```sql
SELECT
    dc.name AS distribution_center,
    dp.category,
    COUNT(*) AS total_units,
    SUM(fi.is_sold) AS sold_units,
    COUNT(*) - SUM(fi.is_sold) AS in_stock_units,
    ROUND(SUM(fi.is_sold)::numeric / NULLIF(COUNT(*), 0) * 100, 2) AS sold_pct
FROM gold.fact_inventory fi
JOIN gold.dim_distribution_center dc ON dc.dc_key = fi.dc_key
JOIN gold.dim_product dp             ON dp.product_key = fi.product_key
GROUP BY dc.name, dp.category
ORDER BY sold_pct DESC;
```
</details>

---

<a id="project-results-and-insights"></a>
## 📌 Project Results and Insights

### Business results

| Finding | Evidence |
|:--|:--|
| **Retention is the dominant problem.** About two in three buyers have not ordered in the 90 days before the snapshot. | Power BI churn measure: 66.27% |
| **There is a recoverable segment.** 13,526 buyers last ordered 31–90 days ago and can still be targeted before they churn. | Power BI at-risk measure |
| **Most registered users never buy.** One in five registered accounts has no order. | 20.11% never-ordered measure |
| **Repeat purchasing is limited.** Roughly 37.5% of buyers have two or more orders. | Power BI repeat measure |
| **The funnel is wide at the top.** 680,952 sessions and 180,952 purchasing sessions produce a 26.57% session-level conversion rate. | Events snapshot + Power BI measure |
| **Delivery is not the bottleneck.** Delivered orders take about 3.9 days on average (0–8 days). | Power BI delivery measures |
| **Acquisition source is not a strong churn differentiator.** Churn is roughly 66% across sources; signup age and customer tenure separate better. | Power BI churn page + documentation |

### Machine learning results

The committed benchmark compares four classifiers on customer-level features built from orders **before 2021-06-08**:

| Model | Accuracy | ROC-AUC | PR-AUC | F1 (active) |
|:--|------:|------:|------:|------:|
| Logistic Regression | 0.553 | 0.576 | 0.391 | 0.456 |
| Decision Tree | 0.573 | 0.574 | 0.398 | 0.430 |
| **Random Forest** | **0.584** | **0.585** | **0.418** | **0.424** |
| XGBoost | 0.574 | 0.572 | 0.411 | 0.418 |

<sub>Values read from the committed `reports/model_comparison.png`; the figure is generated by the notebook. Random Forest leads on accuracy, ROC-AUC, and PR-AUC in this run.</sub>

**Interpretation, stated carefully:** a ROC-AUC around 0.58 is a **weak ranking signal**, not a production-ready churn model. The value of the notebook is the methodology: a strict feature cutoff, independent aggregation checks, 5-fold CV, out-of-fold threshold tuning, a majority-class baseline, and feature importance that is consistent with customer behavior. The top features in the committed run are `recency`, `total_profit`, `tenure_days`, `avg_order_value`, `total_revenue`, and `age`.

<p align="center">
  <img src="reports/model_comparison.png" alt="Model performance comparison across accuracy, F1, ROC-AUC, and PR-AUC" width="48%"/>
  <img src="reports/feature_importance.png" alt="Random Forest feature importance" width="48%"/>
</p>

### Data quality results

- **7/7 primary keys** are null-free and duplicate-free in the cleaned snapshot.
- **9/9 declared foreign-key relationships** have zero orphans.
- **6/7 schemas** match exactly; `inventory_items` adds the derived `available` flag.
- Missing values are concentrated in lifecycle timestamps and guest events, and are documented rather than silently imputed.
- The notebook extraction cross-check and leakage guard pass before modeling.

### Scope and caveats

These are descriptive results from a fixed snapshot, not causal claims. There is no real-time ingestion, no SLA, no production scheduler for Gold/dbt/BI, and no model monitoring. The ML result should be treated as a benchmark, not a deployed decision system.

---

<a id="future-improvements"></a>
## 🛣️ Future Improvements

| Priority | Improvement | Why it matters |
|:--|:--|:--|
| **High** | Extend the Airflow DAG to validation, Gold, dbt, and a BI refresh | The orchestration boundary is currently the biggest operational gap |
| **High** | Add dbt tests, `sources.yml`, and exposures | Make the analytics layer self-verifying and lineage-aware |
| **High** | Add CI for pytest, SQL linting, and dbt parse | Catch regressions before merge |
| **Medium** | Replace the full Gold rebuild with merge/upsert facts | Reduce runtime and enable incremental refreshes |
| **Medium** | Convert cleaning notebooks to parameterized scripts | Make the pipeline fully headless and testable end to end |
| **Medium** | Add an integration test against a disposable PostgreSQL instance | Cover the loader and Gold SQL, not just mocked units |
| **Medium** | Parameterize the Power BI Parquet path and commit a `.pbix` + screenshot | Improve reproducibility and portfolio presentation |
| **Medium** | Persist the churn model and add monitoring/retraining | Turn the benchmark into an operable ML artifact |
| **Low** | Add data-quality gates that fail the pipeline | The validation notebook currently reports but does not block |
| **Low** | Add partitioned Parquet and incremental transformations | Prepare for larger data volumes |
| **Low** | Define a Bronze ingestion contract | Make the source boundary explicit and testable |

---

<a id="contributors"></a>
## 👥 Contributors

| Contributor | Contribution |
|:--|:--|
| **Amr Etman** — [@amretman77](https://github.com/amretman77) | Pipeline, Silver loader, Gold galaxy schema, dbt models, ML notebook, tests, documentation |
| **Mennatullah Saad** | Power BI report and report documentation |
| **Ziad Khaled** | GUI work and ML model improvements |

Built as part of the **Digital Egypt Pioneers Initiative (DEPI)** — Data Engineering Track.

### Contributing

1. Fork the repository.
2. Create a branch: `git checkout -b feature/my-improvement`.
3. Make a focused change and run `uv run pytest tests/ -v`.
4. Open a pull request with the problem, the change, and the verification steps.

> No license file is currently included in this repository. Contact the maintainer before redistributing or reusing the code outside this project.

---

<div align="center">

**If this project is useful as a reference, a star is appreciated.**

<sub>Python · PostgreSQL · Parquet · Airflow · dbt · Power BI · scikit-learn</sub>

</div>

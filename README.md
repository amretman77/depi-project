<p align="center">
  <img src="https://img.shields.io/badge/Data_Engineering-ETL_Pipeline-6366F1?style=for-the-badge" alt="Data Engineering"/>
  <img src="https://img.shields.io/badge/Python-3.13-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python"/>
  <img src="https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white" alt="PostgreSQL"/>
  <img src="https://img.shields.io/badge/dbt-FF694B?style=for-the-badge&logo=dbt&logoColor=white" alt="dbt"/>
  <img src="https://img.shields.io/badge/scikit--learn-F7931E?style=for-the-badge&logo=scikitlearn&logoColor=white" alt="scikit-learn"/>
  <img src="https://img.shields.io/badge/Apache_Parquet-50ABF1?style=for-the-badge&logo=apacheparquet&logoColor=white" alt="Parquet"/>
</p>

<h1 align="center">🏗️ DEPI E-Commerce Data Warehouse</h1>

<h3 align="center">
  <em>From raw clickstream to boardroom-ready insight — one pipeline, every layer.</em>
</h3>

<p align="center">
  An end-to-end data engineering project that ingests <b>3.4M+ records</b>, cleans and validates them,
  loads a <b>Bronze → Silver → Gold</b> medallion warehouse, models a <b>galaxy schema</b>,
  and layers <b>dbt analytics</b> and <b>machine learning</b> on top.
</p>

<p align="center">
  <a href="#-at-a-glance"><b>At a Glance</b></a> •
  <a href="#-architecture"><b>Architecture</b></a> •
  <a href="#-the-data-journey"><b>Data Journey</b></a> •
  <a href="#-warehouse-data-model"><b>Data Model</b></a> •
  <a href="#-data-quality"><b>Data Quality</b></a> •
  <a href="#-machine-learning"><b>ML</b></a> •
  <a href="#-analytics-marts"><b>Analytics</b></a> •
  <a href="#-quickstart"><b>Quickstart</b></a> •
  <a href="#-testing"><b>Testing</b></a> •
  <a href="docs/PROJECT_GUIDE.md"><b>📖 Project Guide</b></a>
</p>

<p align="center">
  <a href="https://github.com/amretman77/depi-project/stargazers">
    <img src="https://img.shields.io/github/stars/amretman77/depi-project?style=flat-square&color=f5c542" alt="Stars"/>
  </a>
  <a href="https://github.com/amretman77/depi-project/network/members">
    <img src="https://img.shields.io/github/forks/amretman77/depi-project?style=flat-square" alt="Forks"/>
  </a>
  <img src="https://img.shields.io/github/last-commit/amretman77/depi-project?style=flat-square" alt="Last commit"/>
  <img src="https://img.shields.io/badge/tests-60%20passing-2ea44f?style=flat-square" alt="Tests"/>
  <img src="https://img.shields.io/badge/records-3.4M%2B-8b5cf6?style=flat-square" alt="Records"/>
</p>

---

## 🌟 At a Glance

> **TL;DR** — A production-style data platform built from scratch: ingest, clean, validate, model, analyze, predict.

| 🏆 Metric | Value |
|:--|:--|
| **Records processed** | **3,423,538** cleaned rows |
| **Tables modeled** | 9 (7 core sources + reviews + derived activity) |
| **Warehouse layers** | Bronze → Silver → Gold |
| **Gold model** | **3 fact tables** + **6 dimensions** + 1 analytics view |
| **Analytics marts** | 10 dbt models |
| **ML models benchmarked** | 4 (Logistic Regression, Decision Tree, Random Forest, XGBoost) |
| **Automated tests** | **60 passing** |
| **Engineering coverage** | Ingestion, cleaning, validation, incremental loading, dimensional modeling, BI marts, ML |

### ✨ What makes this project special?

<table>
<tr>
<td width="50%">

**🧱 Built like a real platform**
- Layered medallion architecture with clear contracts
- Incremental Silver loads using primary-key high-water marks
- Atomic per-table transactions with deduplication
- Star/galaxy schema with unknown-member handling

</td>
<td width="50%">

**🔬 Quality is engineered in**
- Reusable cleaning & validation library
- Schema, primary-key, and foreign-key audit reports
- 60 unit tests across cleaning, DB, and ETL code
- Leakage-safe ML feature pipeline with a strict time cutoff

</td>
</tr>
<tr>
<td width="50%">

**📊 Analytics on top of the warehouse**
- 10 dbt marts for revenue, customers, products, inventory, and geography
- Business-ready SQL views — no re-cleaning needed
- Query examples for revenue, retention, and conversion

</td>
<td width="50%">

**🤖 An ML story, not just a table dump**
- Customer churn/activity prediction from Gold-layer features
- 4-model benchmark + 5-fold cross-validation
- Threshold tuning, ROC/PR curves, feature importance

</td>
</tr>
</table>

---

## 🏛️ Architecture

```mermaid
flowchart LR
    subgraph SRC["🗄️ Source"]
        B[("PostgreSQL<br/>bronze schema<br/>9 tables")]
    end

    subgraph CLEAN["🧹 Cleaning & Contract"]
        NB["8 Jupyter<br/>notebooks"]
        PQ["Apache Parquet<br/>cleaned_data/<br/>3.4M rows"]
        VAL["Validation<br/>schema · PK · FK · nulls"]
    end

    subgraph SILVER["🥈 Silver"]
        S[("PostgreSQL<br/>silver schema<br/>typed + deduplicated")]
        INC["Incremental loader<br/>MAX(pk) high-water mark"]
    end

    subgraph GOLD["🥇 Gold"]
        D["6 dimensions"]
        F["3 facts"]
        V["vw_customer_activity"]
    end

    subgraph SERVE["📈 Serve"]
        DBT["10 dbt marts"]
        ML["Churn prediction<br/>4 models"]
        BI["BI / SQL<br/>analytics"]
    end

    B -->|"load_table()"| NB
    NB -->|"clean + cast"| PQ
    PQ --> VAL
    PQ -->|"read parquet"| INC
    INC -->|"append new rows"| S
    S -->|"galaxy_schema_etl.sql"| D
    S -->|"galaxy_schema_etl.sql"| F
    F --> V
    D --> DBT
    F --> DBT
    F --> ML
    DBT --> BI
    V --> ML
```

<p align="center">
  <a href="sql/gold/galaxy_schema.svg"><b>📐 Open the full-resolution galaxy schema diagram →</b></a>
</p>

### 🧭 The three-layer promise

| Layer | Question it answers | Stored as | Guarantee |
|:--|:--|:--|:--|
| 🥉 **Bronze** | *What did the source system send us?* | PostgreSQL schema | Raw, untouched operational data |
| 🥈 **Silver** | *Is it clean, typed, and unique?* | PostgreSQL schema + Parquet | Validated, deduplicated, analysis-safe rows |
| 🥇 **Gold** | *What does the business need to know?* | PostgreSQL galaxy schema | Conformed dimensions + measurable facts |

---

## 🔄 The Data Journey

```mermaid
flowchart TD
    A["1️⃣ EXTRACT<br/>Read each table from bronze"] --> B["2️⃣ CLEAN<br/>Cast · drop unused columns · handle nulls · dedupe"]
    B --> C["3️⃣ EXPORT<br/>Write cleaned_data/*.parquet"]
    C --> D["4️⃣ VALIDATE<br/>Schema · PK · FK · missing values"]
    D --> E["5️⃣ LOAD SILVER<br/>Incremental append after MAX(pk)"]
    E --> F["6️⃣ MODEL GOLD<br/>Dimensions → facts → view"]
    F --> G["7️⃣ SERVE<br/>dbt marts · SQL · ML"]

    style A fill:#fef3c7,stroke:#f59e0b,color:#78350f
    style B fill:#dbeafe,stroke:#3b82f6,color:#1e3a8a
    style C fill:#e0e7ff,stroke:#6366f1,color:#312e81
    style D fill:#dcfce7,stroke:#22c55e,color:#14532d
    style E fill:#f3e8ff,stroke:#a855f7,color:#4c1d95
    style F fill:#fce7f3,stroke:#ec4899,color:#831843
    style G fill:#ccfbf1,stroke:#14b8a6,color:#134e4a
```

### Dataset at a glance

| Table | Rows | Columns | What it holds |
|:--|------:|------:|:--|
| `events` | 2,420,738 | 14 | Browsing & interaction clickstream |
| `inventory_items` | 487,901 | 12 | Product inventory units |
| `order_items` | 180,952 | 7 | Individual line items in orders |
| `orders` | 124,923 | 8 | Order lifecycle & statuses |
| `users` | 100,000 | 12 | Customer profiles & demographics |
| `customer_activity` | 79,894 | 4 | Derived first/last order + recency |
| `products` | 29,120 | 8 | Product catalog & pricing |
| `distribution_centers` | 10 | 2 | Warehouse locations |
| **Total** | **3,423,538** | | **~193 MB of clean Parquet** |

> Also modeled in the Silver DDL: `customer_reviews` (11,266 rows) for rating/review analytics.

---

## 🗄️ Warehouse Data Model

### Galaxy schema — 3 facts sharing 6 conformed dimensions

```mermaid
erDiagram
    dim_date ||--o{ fact_sales : "order / ship / deliver / return dates"
    dim_user ||--o{ fact_sales : "who bought"
    dim_product ||--o{ fact_sales : "what was bought"
    dim_product ||--o{ fact_inventory : "what is stocked"
    dim_distribution_center ||--o{ fact_inventory : "where it is stored"
    dim_date ||--o{ fact_inventory : "created / sold dates"
    dim_user ||--o{ fact_events : "who browsed"
    dim_product ||--o{ fact_events : "product viewed"
    dim_location ||--o{ fact_events : "where from"
    dim_event_profile ||--o{ fact_events : "event type x browser x source"
    dim_date ||--o{ fact_events : "when"

    dim_date {
        int date_key PK
        date full_date
        smallint year
        smallint month
        smallint quarter
    }
    dim_user {
        int user_key PK
        text user_id
        varchar age_group
        varchar gender
        varchar acquisition_source
        int location_key FK
    }
    dim_product {
        int product_key PK
        text product_id
        varchar brand
        varchar category
        numeric retail_price
    }
    dim_location {
        int location_key PK
        varchar city
        varchar state
        varchar country
    }
    dim_distribution_center {
        int dc_key PK
        text dc_id
        varchar name
    }
    dim_event_profile {
        int event_profile_key PK
        varchar event_type
        varchar browser
        varchar traffic_source
    }
    fact_sales {
        text order_item_id PK
        text order_id
        int user_key FK
        int product_key FK
        int order_date_key FK
        numeric sale_price
        numeric cost
        numeric profit
    }
    fact_inventory {
        text inventory_item_id PK
        int product_key FK
        int dc_key FK
        numeric cost
        int available
        smallint is_sold
    }
    fact_events {
        text event_id PK
        text session_id
        int user_key FK
        int location_key FK
        int event_profile_key FK
        timestamp event_ts
    }
```

### Fact tables — the *what happened*

| Fact | Grain | Key measures | Rows |
|:--|:--|:--|------:|
| **`fact_sales`** | One row per order item | `sale_price`, `cost`, `profit` | 180,952 |
| **`fact_inventory`** | One row per inventory unit | `cost`, `available`, `is_sold` | 487,901 |
| **`fact_events`** | One row per user event | `event_ts`, `sequence_number` | 2,420,738 |

### Dimension tables — the *who, what, where, when*

| Dimension | Business meaning | Notable attributes |
|:--|:--|:--|
| **`dim_date`** | Calendar spine | day, month, quarter, weekday, year |
| **`dim_user`** | Customer profile | age group, gender, acquisition source, location |
| **`dim_product`** | Product catalog | brand, category, department, retail price, cost |
| **`dim_location`** | Geography | city, state, country, postal code |
| **`dim_distribution_center`** | Fulfillment location | center name |
| **`dim_event_profile`** | Event context | event type × browser × traffic source |

### 🧠 Modeling decisions worth noticing

- **Galaxy over a single star** — sales, inventory, and clickstream are different processes with different grains; they share dimensions without being forced into one fact.
- **`-1` unknown members** — every dimension has an "Unknown"/"Guest" row so fact-table foreign keys never break.
- **Degenerate dimensions** — `order_id`, `inventory_item_id`, and `session_id` stay on the fact where they belong.
- **Derived measures** — `profit = sale_price − cost`, using the actual inventory-unit cost with a product-cost fallback.
- **One analytics view** — `gold.vw_customer_activity` turns transactions into first/last order dates, recency, and an `is_active` flag.

---

## ✅ Data Quality

Validation is a first-class stage, not an afterthought. The notebook [`validation/01_schema_validation.ipynb`](validation/01_schema_validation.ipynb) produces CSV audit reports in [`validation/reports/`](validation/reports/).

| Check | Report | Latest result |
|:--|:--|:--|
| **Schema contract** | `schema_report.csv` | 6/7 tables match exactly* |
| **Primary keys** | `primary_key_report.csv` | 7/7 valid — 0 nulls, 0 duplicates ✅ |
| **Foreign keys** | `foreign_key_report.csv` | 9/9 relationships — 0 orphans ✅ |
| **Missing values** | `missing_values_report.csv` | Documented per column with percentages |

<sub>*`inventory_items` intentionally adds a derived `available` flag — the only "extra" column in the audit.</sub>

### 🔍 Findings that matter

- `events.user_id` is **46.4% null** — these are guest sessions, explicitly labeled `user_type = 'guest'`.
- `orders.returned_at` is **89.9% null** — most orders are never returned; null is meaningful, not missing.
- `inventory_items.sold_at` is **62.9% null** — unsold stock, correctly captured by `is_sold = 0`.
- All 9 declared foreign-key relationships have **zero orphans**.

### 🧰 Reusable validation toolkit

`src/depi_project/cleaning/check.py` exposes small, composable checks:

```python
from depi_project.cleaning.check import *

check_dataframe(df)                    # type guard
numerical_data(df)                     # numeric column selector
categorical_data(df)                   # text/category/bool selector
check_missing_values(df)               # null counts + percentages
check_duplicates(df)                   # duplicate-row report
numeric_validity_checks(df, ["price"]) # positivity constraints
categorical_validity_checks(df)        # empty-string detection
validate_dataframe(df)                 # full profile in one call
```

---

## 🤖 Machine Learning

The warehouse is not the finish line. [`notebooks/customer_churn_prediction.ipynb`](notebooks/customer_churn_prediction.ipynb) uses the **Gold layer as a feature store** to predict whether a customer will remain active.

### 🎯 Problem framing

| Item | Definition |
|:--|:--|
| **Target** | `is_active` — 1 if the customer ordered within 365 days before `2022-06-08`, else 0 |
| **Grain** | One row per customer |
| **Features** | 20 engineered behavioral, monetary, and demographic features |
| **Leakage guard** | Every feature uses **only orders before `2021-06-08`**; the label window is never visible to the model |
| **Models** | Logistic Regression · Decision Tree · Random Forest · XGBoost |
| **Validation** | Stratified 80/20 split + 5-fold cross-validation |
| **Tuning** | Decision threshold chosen on out-of-fold predictions to maximize macro-F1 |

### 🔬 Feature families

| Family | Examples |
|:--|:--|
| **Recency** | `recency`, `days_since_last_order`, `orders_last_90d`, `orders_last_180d` |
| **Frequency** | `total_orders`, `purchase_frequency`, `avg_days_between_orders` |
| **Monetary** | `total_revenue`, `total_profit`, `avg_order_value`, `revenue_last_180d` |
| **Breadth** | `distinct_categories`, `distinct_departments`, `avg_items_per_order` |
| **Tenure** | `customer_lifetime_days`, `tenure_days` |
| **Demographics** | `age`, `gender`, `acquisition_source` |

### 🖼️ Model diagnostics

<p align="center">
  <img src="reports/model_comparison.png" alt="Model comparison" width="48%"/>
  <img src="reports/roc_curves.png" alt="ROC curves" width="48%"/>
</p>
<p align="center">
  <img src="reports/feature_importance.png" alt="Feature importance" width="48%"/>
  <img src="reports/confusion_matrices.png" alt="Confusion matrices" width="48%"/>
</p>

<sub>All figures are generated by the notebook and saved to [`reports/`](reports/). The notebook also produces precision-recall curves, target balance, feature distributions, and a correlation matrix.</sub>

### 🧪 Why the methodology is trustworthy

- ✅ **No leakage** — feature cutoff is strictly before the label window.
- ✅ **No test-set tuning** — thresholds are selected on out-of-fold training predictions.
- ✅ **No single-split optimism** — 5-fold CV ranks models, not one lucky split.
- ✅ **Baseline comparison** — every model is checked against the majority-class baseline.
- ✅ **Cross-checked extraction** — a separate item-grain query validates every aggregate before modeling.

---

## 📈 Analytics Marts

Ten dbt models sit on top of the Gold schema, so analysts query business concepts instead of rebuilding joins.

| dbt mart | Business question |
|:--|:--|
| `vw_monthly_sales` | Revenue, profit, margin, AOV, and orders by month |
| `vw_orders` | Order-level view with ship/deliver lead times and returns |
| `vw_customer_activity` | First/last order, recency, and active flag per customer |
| `vw_customer_segments` | New / Returning / Loyal / Churned segmentation |
| `vw_age_group_revenue` | Which age groups drive revenue? |
| `vw_category_performance` | Revenue, margin, and return rate by category |
| `vw_product_performance` | Best products by revenue, profit, and returns |
| `vw_brand_performance` | Brand-level revenue and profit margin |
| `vw_sales_by_location` | Geographic revenue and customer distribution |
| `vw_inventory_status` | Sell-through and in-stock cost by center/category |

```bash
cd depi_dbt/depi_analytics_new
dbt run          # build all 10 marts
dbt docs generate && dbt docs serve   # explore lineage & docs
```

> dbt requires a profile pointing at the same PostgreSQL warehouse. The models reference `gold.*` directly.

### 🧾 Example analytical queries

<details>
<summary><b>💰 Revenue by product category</b></summary>

```sql
SELECT dp.category,
       SUM(fs.sale_price) AS total_revenue,
       SUM(fs.profit)     AS total_profit,
       COUNT(*)           AS items_sold,
       ROUND(SUM(fs.profit) / NULLIF(SUM(fs.sale_price), 0) * 100, 2) AS margin_pct
FROM   gold.fact_sales fs
JOIN   gold.dim_product dp ON dp.product_key = fs.product_key
GROUP  BY dp.category
ORDER  BY total_revenue DESC;
```
</details>

<details>
<summary><b>📅 Monthly sales trend</b></summary>

```sql
SELECT dd.year, dd.month, dd.month_name,
       SUM(fs.sale_price)          AS revenue,
       SUM(fs.profit)              AS profit,
       COUNT(DISTINCT fs.order_id) AS orders
FROM   gold.fact_sales fs
JOIN   gold.dim_date dd ON dd.date_key = fs.order_date_key
GROUP  BY dd.year, dd.month, dd.month_name
ORDER  BY dd.year, dd.month;
```
</details>

<details>
<summary><b>🧑‍🤝‍🧑 Customer segmentation by recency</b></summary>

```sql
SELECT CASE
         WHEN days_since_last_order <= 30  THEN 'Active'
         WHEN days_since_last_order <= 90  THEN 'Warm'
         WHEN days_since_last_order <= 180 THEN 'At Risk'
         ELSE 'Churned'
       END AS segment,
       COUNT(*) AS customers
FROM   gold.vw_customer_activity
GROUP  BY segment
ORDER  BY customers DESC;
```
</details>

<details>
<summary><b>🔀 Traffic sources and purchase events</b></summary>

```sql
SELECT dep.traffic_source,
       COUNT(*) AS total_events,
       COUNT(*) FILTER (WHERE dep.event_type = 'purchase') AS purchases
FROM   gold.fact_events fe
JOIN   gold.dim_event_profile dep ON dep.event_profile_key = fe.event_profile_key
GROUP  BY dep.traffic_source
ORDER  BY purchases DESC;
```
</details>

---

## 🚀 Quickstart

### Prerequisites

- **Python 3.13+**
- **PostgreSQL** with the `bronze` schema populated
- **[uv](https://docs.astral.sh/uv/)** package manager
- *(optional)* **dbt-postgres** for the analytics marts

### 1 · Install

```bash
git clone https://github.com/amretman77/depi-project.git
cd depi-project
uv sync
```

### 2 · Configure the environment

```bash
cp .env.example .env
```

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

### 3 · Run the pipeline

```bash
# ── Clean & export (run the 8 notebooks in order)
uv run jupyter lab notebooks/

# ── Validate cleaned data → CSV reports
uv run jupyter lab validation/01_schema_validation.ipynb

# ── Incrementally load Silver
uv run python -m depi_project.etl.silver.load_script

# ── Build the Gold galaxy schema
set -a && source .env && set +a
psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" \
     -f sql/gold/galaxy_schema_etl.sql

# ── Optional: build analytics marts
cd depi_dbt/depi_analytics_new && dbt run
```

### 4 · Verify

```bash
uv run pytest tests/ -v
# ======================== 60 passed ========================
```

Expected Gold row counts are checked at the end of `galaxy_schema_etl.sql`:

| Object | Expected rows |
|:--|------:|
| `gold.fact_sales` | 180,952 |
| `gold.fact_inventory` | 487,901 |
| `gold.fact_events` | 2,420,738 |
| `gold.dim_user` | 100,001 |
| `gold.dim_product` | 29,121 |
| `gold.vw_customer_activity` | 79,894 |

---

## 🗂️ Repository Structure

```text
depi-project/
│
├── 📦 src/depi_project/                 # Installable Python package
│   ├── cleaning/
│   │   └── check.py                     # Reusable data-quality toolkit
│   ├── dbconnection/
│   │   └── connection.py                # Cached SQLAlchemy engine factory
│   └── etl/
│       ├── bronze/
│       │   └── loader.py                # Schema-qualified source reader
│       ├── silver/
│       │   └── load_script.py           # Incremental Parquet → Silver loader
│       └── gold/                        # Gold modeled via SQL
│
├── 📓 notebooks/                        # Cleaning & analysis notebooks
│   ├── distribution_centers.ipynb
│   ├── events.ipynb
│   ├── inventory_items.ipynb
│   ├── order_items.ipynb
│   ├── orders.ipynb
│   ├── products.ipynb
│   ├── users.ipynb
│   ├── user_info.ipynb                  # Derives customer_activity
│   └── customer_churn_prediction.ipynb  # End-to-end ML pipeline
│
├── 🔍 validation/
│   ├── 01_schema_validation.ipynb
│   └── reports/                         # Generated CSV audit reports
│
├── 🧱 sql/
│   ├── silver/create/schema.sql         # Silver DDL
│   └── gold/
│       ├── galaxy_schema_etl.sql        # Dimensions + facts + view
│       └── galaxy_schema.svg            # Visual schema diagram
│
├── 📊 depi_dbt/depi_analytics_new/      # 10 analytical dbt models
│   └── models/
│
├── 🖼️ reports/                          # ML & EDA figures
├── 📁 cleaned_data/                     # Parquet outputs (gitignored)
├── 🧪 tests/                            # 60 pytest tests
├── 📖 docs/PROJECT_GUIDE.md             # Friendly project walkthrough
├── .env.example
├── pyproject.toml
└── uv.lock
```

---

## 🛠️ Tech Stack

| Layer | Tools |
|:--|:--|
| **Language** | Python 3.13 |
| **Database** | PostgreSQL |
| **DB toolkit** | SQLAlchemy 2.x · psycopg2 |
| **Data processing** | Pandas · PyArrow |
| **Storage format** | Apache Parquet |
| **Modeling** | SQL (galaxy schema) · dbt |
| **Analytics engine** | DuckDB (ad-hoc) · PostgreSQL |
| **Machine learning** | scikit-learn · XGBoost |
| **Visualization** | Matplotlib · Seaborn |
| **Notebooks** | Jupyter |
| **Testing** | pytest (60 tests) |
| **Packaging** | uv · `pyproject.toml` |

---

## 🧪 Testing

```bash
uv run pytest tests/ -v
```

| Test module | Focus | Tests |
|:--|:--|------:|
| `test_cleaning.py` | Validation helpers, type guards, null/duplicate/validity checks | 39 |
| `test_silver_loader.py` | Incremental filtering, dedupe, ordering, schema creation, full load | 14 |
| `test_connection.py` | Engine configuration & connection behavior | 4 |
| `test_bronze_loader.py` | Source-table loading contract | 3 |
| **Total** | | **60** ✅ |

The Silver loader tests run entirely with mocks and temporary Parquet files — **no live database required**.

---

## 💡 Design Decisions

<details>
<summary><b>Why Parquet between Bronze and Silver?</b></summary>

Parquet is the contract between exploration and production loading: it is columnar, compressed, typed, and portable. Notebooks can iterate quickly, while the loader gets a stable, replayable input. The full cleaned dataset is ~193 MB instead of gigabytes of raw rows.
</details>

<details>
<summary><b>Why a galaxy schema instead of one wide table?</b></summary>

Sales, inventory, and events have different grains and different business processes. A galaxy schema lets each fact stay true to its grain while sharing conformed dimensions — avoiding both fan-out and redundant wide tables.
</details>

<details>
<summary><b>Why primary-key high-water marks?</b></summary>

Each Silver table has a natural key (`id` or `order_id`). The loader reads `MAX(pk)` inside the same transaction as the append, filters to newer rows, deduplicates, and inserts in chunks. Re-running is safe: no duplicate loads, no separate watermark table to drift.
</details>

<details>
<summary><b>Why SQL for the Gold layer?</b></summary>

The transformations are set-based joins and window-free aggregations. SQL keeps them transparent, reviewable, and portable — and makes the dimensional model the single source of truth. The entire Gold layer is reproducible from `galaxy_schema_etl.sql`.
</details>

<details>
<summary><b>Why notebooks for cleaning?</b></summary>

Cleaning is exploratory: profiling, outlier inspection, and decisions need a narrative. The notebooks document *why* each transformation exists. Converting them to orchestrated scripts is on the roadmap.
</details>

<details>
<summary><b>Why build ML on the Gold layer?</b></summary>

The warehouse already guarantees conformed keys and clean joins. Features are computed from `fact_sales` + `dim_user` + `dim_date` with a strict time cutoff — the model inherits the warehouse's quality instead of re-cleaning raw data.
</details>

---

## 🗺️ Roadmap

- [ ] **Airflow orchestration** — one DAG for cleaning → validation → Silver → Gold → marts
- [ ] **Notebook → script migration** — make the cleaning layer fully headless
- [ ] **Incremental Gold** — merge/upsert facts instead of a full rebuild
- [ ] **Quality gates** — fail the pipeline automatically on validation errors
- [ ] **CI/CD** — GitHub Actions for tests, linting, and SQL checks
- [ ] **Semantic layer** — dbt metrics + exposures for BI tools
- [ ] **Dashboard layer** — Metabase / Power BI / Superset on the Gold schema
- [ ] **MLOps** — persist the churn model, add monitoring and retraining

---

## 📖 Documentation

| Document | What you'll learn |
|:--|:--|
| **[Project Guide](docs/PROJECT_GUIDE.md)** | A beginner-friendly tour: mental model, one-order walkthrough, schema reading, glossary, troubleshooting |
| **[Galaxy schema SVG](sql/gold/galaxy_schema.svg)** | Full-resolution warehouse diagram |
| **[Validation reports](validation/reports/)** | Actual data-quality audit output |
| **[ML notebook](notebooks/customer_churn_prediction.ipynb)** | Feature engineering, model benchmark, evaluation |

---

## 👤 Author

**Amr Etman**

<p>
  <a href="https://github.com/amretman77"><img src="https://img.shields.io/badge/GitHub-amretman77-181717?style=flat-square&logo=github" alt="GitHub"/></a>
  <a href="mailto:amretman12132@gmail.com"><img src="https://img.shields.io/badge/Email-amretman12132%40gmail.com-EA4335?style=flat-square&logo=gmail&logoColor=white" alt="Email"/></a>
</p>

Built as part of the **Digital Egypt Pioneers Initiative (DEPI)** — Data Engineering Track.

---

## 🤝 Contributing

Contributions, ideas, and feedback are welcome!

1. Fork the repository
2. Create a branch: `git checkout -b feature/my-feature`
3. Commit: `git commit -m 'Add my feature'`
4. Push: `git push origin feature/my-feature`
5. Open a Pull Request

---

<p align="center">
  <b>⭐ If this project helped you learn something, consider giving it a star — it makes the next late-night debugging session worth it.</b>
</p>

<p align="center">
  <sub>Built with Python, PostgreSQL, Parquet, dbt, curiosity, and far too much coffee ☕</sub>
</p>

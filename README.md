<p align="center">
  <img src="https://img.shields.io/badge/Data_Engineering-ETL_Pipeline-blue?style=for-the-badge" alt="Data Engineering"/>
  <img src="https://img.shields.io/badge/Python-3.13-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python"/>
  <img src="https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white" alt="PostgreSQL"/>
  <img src="https://img.shields.io/badge/SQLAlchemy-D71F00?style=for-the-badge&logo=sqlalchemy&logoColor=white" alt="SQLAlchemy"/>
  <img src="https://img.shields.io/badge/Pandas-150458?style=for-the-badge&logo=pandas&logoColor=white" alt="Pandas"/>
</p>

<h1 align="center">🏗️ DEPI E-Commerce Data Warehouse</h1>

<p align="center">
  <b>An end-to-end ETL pipeline that extracts, cleans, validates, and models e-commerce data through a Bronze → Silver → Gold medallion architecture into a star/galaxy schema data warehouse.</b>
</p>

<p align="center">
  <a href="#-overview">Overview</a> •
  <a href="#-key-features">Features</a> •
  <a href="#-architecture">Architecture</a> •
  <a href="#-data-pipeline-workflow">Pipeline</a> •
  <a href="#-database-architecture">Database</a> •
  <a href="#-data-quality--validation">Validation</a> •
  <a href="#-getting-started">Setup</a> •
  <a href="#-running-the-pipeline">Run</a> •
  <a href="#-analytical-use-cases">Analytics</a> •
  <a href="#-roadmap">Roadmap</a>
</p>

---

## 📋 Overview

This project builds a **data warehouse** for a fictional e-commerce platform as part of the **DEPI (Digital Egypt Pioneers Initiative)** program. It processes **3.4M+ records** across 9 tables through a layered medallion architecture, transforming raw operational data into an analytics-ready **galaxy schema** (multi-fact star schema).

### Objectives

- Extract raw data from the source PostgreSQL database (Bronze layer)
- Clean and standardize DataFrames in dedicated transformation modules
- Load cleaned data into a Silver schema with a simple Full Refresh strategy
- Transform Silver tables into a dimensional model (Gold layer) with 3 fact tables and 6 dimension tables
- Validate data quality at every layer (schema, PK, FK, missing values)
- Maintain a reproducible, testable, and well-structured codebase ready for Airflow orchestration

---

## ✨ Key Features

| Feature | Description |
|---------|-------------|
| **Medallion Architecture** | Bronze → Silver → Gold layered data processing |
| **Separated ETL Stages** | Extract, Transform, and Load live in dedicated modules |
| **Full Refresh Loading** | Static Silver snapshots are replaced atomically on every run |
| **Galaxy Schema** | 3 fact tables + 6 dimensions supporting sales, inventory, and event analytics |
| **Data Quality Framework** | Automated validation for schemas, primary keys, foreign keys, and missing values |
| **Reusable Cleaning Library** | Pure DataFrame modules with type-checking, duplicate detection, and validity checks |
| **Transactional Loads** | The whole Silver refresh runs in one database transaction |
| **Unit Tests** | pytest tests covering cleaning functions, DB connection, and ETL stages |

---

## 🏛️ Architecture

```mermaid
flowchart LR
    subgraph SRC ["🗄️ Source Database"]
        B_DB["PostgreSQL\n(Bronze Schema)"]
    end

    subgraph TRANSFORM ["🧹 Transform Layer"]
        CLEAN["cleaning/*.py\nclean_&lt;table&gt;(df)"]
    end

    subgraph SILVER ["🥈 Silver Layer"]
        S_DB["PostgreSQL\n(Silver Schema)"]
    end

    subgraph GOLD ["🥇 Gold Layer"]
        DIM["Dimensions\n(6 tables)"]
        FACT["Facts\n(3 tables)"]
        VIEW["Views"]
    end

    B_DB -->|"Extract: load_table()"| CLEAN
    CLEAN -->|"Load: load_to_silver()\nFull Refresh"| S_DB
    S_DB -->|"SQL Transforms"| DIM
    S_DB -->|"SQL Transforms"| FACT
    FACT --- VIEW
```

---

## 🔄 Data Pipeline Workflow

```mermaid
flowchart TD
    A["1️⃣ EXTRACT\nRead Bronze tables with Pandas\n(etl/bronze/loader.py)"] --> B["2️⃣ TRANSFORM\nClean DataFrames only\n(cleaning/*.py)"]
    B --> C["3️⃣ LOAD SILVER\nFull Refresh: DELETE + append\n(etl/silver/loader.py)"]
    C --> D["4️⃣ BUILD GOLD\nModular galaxy schema SQL\n(sql/gold/)"]
    D --> E["5️⃣ VERIFY\nSanity checks on row counts"]
```

The whole flow is available as a single simple entry point in `etl/pipeline.py`:

---

## 📊 Dataset Overview

| Table | Rows | Columns | Description |
|-------|-----:|--------:|-------------|
| `events` | 2,420,738 | 14 | User browsing and interaction events |
| `inventory_items` | 487,901 | 12 | Product inventory tracking |
| `order_items` | 180,952 | 7 | Individual items within orders |
| `orders` | 124,923 | 8 | Customer orders with status tracking |
| `users` | 100,000 | 12 | Customer profiles and demographics |
| `customer_activity` | 79,894 | 4 | Derived: first/last order dates per user |
| `products` | 29,120 | 8 | Product catalog |
| `customer_reviews` | 11,266 | 9 | Product reviews and ratings |
| `distribution_centers` | 10 | 2 | Warehouse locations |

> **Total: ~3.4 million cleaned records**

---

## 🗄️ Database Architecture

### Medallion Layers

```
┌──────────────────────────────────────────────────────────────────┐
│  BRONZE (Source)          Raw data, ingested as-is               │
│  ─────────────────────────────────────────────────────────────── │
│  SILVER (Cleaned)         Cleaned, typed, deduplicated           │
│                           Full Refresh on every pipeline run     │
│  ─────────────────────────────────────────────────────────────── │
│  GOLD (Modeled)           Galaxy schema: 3 facts + 6 dimensions │
│                           Analytics-ready                        │
└──────────────────────────────────────────────────────────────────┘
```

### Gold Layer — Galaxy Schema

The Gold layer implements a **galaxy schema** (multiple fact tables sharing conformed dimensions):

**Dimension Tables:**

| Dimension | Key | Description |
|-----------|-----|-------------|
| `dim_date` | `date_key` | Calendar dimension generated from data range |
| `dim_user` | `user_key` | Customer demographics with age groups |
| `dim_product` | `product_key` | Product catalog with pricing |
| `dim_location` | `location_key` | Geographic dimension (city, state, country) |
| `dim_distribution_center` | `dc_key` | Warehouse locations |
| `dim_event_profile` | `event_profile_key` | Event type × browser × traffic source |

**Fact Tables:**

| Fact | Grain | Measures |
|------|-------|----------|
| `fact_sales` | One row per order item | `sale_price`, `cost`, `profit` |
| `fact_inventory` | One row per inventory item | `cost`, `available`, `is_sold` |
| `fact_events` | One row per user event | `event_ts`, `sequence_number` |

**View:**

| View | Description |
|------|-------------|
| `vw_customer_activity` | First/last order date and recency per customer |

---

## ✅ Data Quality & Validation

Validation is performed via a dedicated notebook (`validation/01_schema_validation.ipynb`) that generates CSV reports:

| Check | Report File | Result |
|-------|-------------|--------|
| **Schema Validation** | `schema_report.csv` | 6/7 tables valid |
| **Primary Key Integrity** | `primary_key_report.csv` | All 7 tables — 0 nulls, 0 duplicates ✅ |
| **Foreign Key Integrity** | `foreign_key_report.csv` | All 9 relationships — 0 orphans ✅ |
| **Missing Values** | `missing_values_report.csv` | Documented per column with percentages |

The `cleaning/check.py` module provides reusable validation functions:
- `check_dataframe()` — Type guard for DataFrame inputs
- `numerical_data()` / `categorical_data()` — Column type selectors
- `check_missing_values()` — Null counts and percentages
- `check_duplicates()` — Duplicate row detection
- `numeric_validity_checks()` — Positive-value constraints
- `categorical_validity_checks()` — Empty string detection

---

## 📁 Repository Structure

```
depi-project/
├── 📂 src/depi_project/           # Main Python package
│   ├── cleaning/                  # TRANSFORM: pure DataFrame cleaning
│   │   ├── check.py               # Data validation helpers
│   │   ├── distribution_centers.py
│   │   ├── events.py
│   │   ├── inventory_items.py
│   │   ├── order_items.py
│   │   ├── orders.py
│   │   ├── products.py
│   │   └── users.py
│   ├── dbconnection/
│   │   └── connection.py           # SQLAlchemy engine factory (PostgreSQL)
│   └── etl/
│       ├── bronze/
│       │   └── loader.py           # EXTRACT: Bronze tables → DataFrames
│       ├── silver/
│       │   └── loader.py           # LOAD: DataFrames → Silver (Full Refresh)
│       ├── pipeline.py             # Simple Extract → Transform → Load runner
│       └── gold/                   # (Gold transforms handled via SQL)
│
├── 📂 notebooks/                   # Data cleaning notebooks (1 per table)
│   ├── distribution_centers.ipynb
│   ├── events.ipynb
│   ├── inventory_items.ipynb
│   ├── order_items.ipynb
│   ├── orders.ipynb
│   ├── products.ipynb
│   ├── users.ipynb
│   └── user_info.ipynb             # Derives customer_activity
│
├── 📂 sql/
│   ├── silver/create/
│   │   └── schema.sql              # Silver table DDL
│   └── gold/
│       ├── ddl/                    # Schema and table creation
│       ├── dml/dimensions/         # One script per dimension load
│       ├── dml/facts/              # One script per fact load
│       ├── views/                  # View creation/refresh
│       ├── validation/             # Row counts and data-quality checks
│       └── README.md               # Gold execution order and dependencies
│
├── 📂 validation/
│   ├── 01_schema_validation.ipynb  # Validation checks notebook
│   └── reports/                    # Generated CSV reports
│       ├── schema_report.csv
│       ├── primary_key_report.csv
│       ├── foreign_key_report.csv
│       └── missing_values_report.csv
│
├── 📂 cleaned_data/                # Legacy Parquet outputs (not used by the ETL)
├── 📂 tests/
│   ├── conftest.py
│   ├── test_cleaning.py
│   ├── test_connection.py
│   ├── test_bronze_loader.py
│   ├── test_silver_loader.py
│   └── test_transformers.py
│
├── .env.example                    # Environment variables template
├── pyproject.toml                  # Project config & dependencies
└── uv.lock                        # Locked dependency versions
```

---

## 🛠️ Tech Stack

| Category | Technology |
|----------|------------|
| **Language** | Python 3.13 |
| **Database** | PostgreSQL |
| **ORM / DB Toolkit** | SQLAlchemy 2.x |
| **DB Driver** | psycopg2 |
| **Data Processing** | Pandas |
| **Analytics Engine** | DuckDB (available for ad-hoc queries) |
| **Package Manager** | uv |
| **Testing** | pytest |
| **Notebooks** | Jupyter |

---

## 🚀 Getting Started

### Prerequisites

- **Python 3.13+**
- **PostgreSQL** database with Bronze schema populated
- **[uv](https://docs.astral.sh/uv/)** package manager

### Installation

```bash
# Clone the repository
git clone https://github.com/amretman77/depi-project.git
cd depi-project

# Install dependencies with uv
uv sync
```

### Environment Variables

Copy the example file and fill in your database credentials:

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

---

## ▶️ Running the Pipeline

### 1. Run the ETL Pipeline (Bronze → Silver)

Run the full Extract → Transform → Load pipeline:

```bash
uv run python -m depi_project.etl.pipeline
```

The pipeline calls three clearly separated stages:
- **Extract** — `etl/bronze/loader.py` reads each Bronze table into a DataFrame.
- **Transform** — `cleaning/<table>.py` applies the existing cleaning logic.
- **Load** — `etl/silver/loader.py` replaces each Silver table using a Full Refresh.

No Parquet files or watermark tables are used. Because the dataset is static,
all Silver tables are cleared (`DELETE`) and reloaded inside one transaction,
preserving their existing structure, indexes, and constraints. If any table fails
to load, the whole refresh is rolled back.

### 2. Validate Data

Run the validation notebook to generate quality reports:

```bash
jupyter notebook validation/01_schema_validation.ipynb
```

Reports are saved to `validation/reports/`.

### 3. Build Gold Layer

The Gold layer is split into modular scripts under `sql/gold/` (DDL, one file per
dimension load, one file per fact load, views, and validation). Run the DDL first,
then dimensions, then facts, then the view and validation checks:

```bash
# See sql/gold/README.md for the full dependency table and execution order.
psql -h $DB_HOST -U $DB_USER -d $DB_NAME -v ON_ERROR_STOP=1 -f sql/gold/ddl/01_create_schema.sql
psql -h $DB_HOST -U $DB_USER -d $DB_NAME -v ON_ERROR_STOP=1 -f sql/gold/dml/dimensions/01_load_dim_date.sql
psql -h $DB_HOST -U $DB_USER -d $DB_NAME -v ON_ERROR_STOP=1 -f sql/gold/dml/dimensions/02_load_dim_location.sql
psql -h $DB_HOST -U $DB_USER -d $DB_NAME -v ON_ERROR_STOP=1 -f sql/gold/dml/dimensions/03_load_dim_user.sql
psql -h $DB_HOST -U $DB_USER -d $DB_NAME -v ON_ERROR_STOP=1 -f sql/gold/dml/dimensions/04_load_dim_product.sql
psql -h $DB_HOST -U $DB_USER -d $DB_NAME -v ON_ERROR_STOP=1 -f sql/gold/dml/dimensions/05_load_dim_distribution_center.sql
psql -h $DB_HOST -U $DB_USER -d $DB_NAME -v ON_ERROR_STOP=1 -f sql/gold/dml/dimensions/06_load_dim_event_profile.sql
psql -h $DB_HOST -U $DB_USER -d $DB_NAME -v ON_ERROR_STOP=1 -f sql/gold/dml/facts/01_load_fact_sales.sql
psql -h $DB_HOST -U $DB_USER -d $DB_NAME -v ON_ERROR_STOP=1 -f sql/gold/dml/facts/02_load_fact_inventory.sql
psql -h $DB_HOST -U $DB_USER -d $DB_NAME -v ON_ERROR_STOP=1 -f sql/gold/dml/facts/03_load_fact_events.sql
psql -h $DB_HOST -U $DB_USER -d $DB_NAME -v ON_ERROR_STOP=1 -f sql/gold/views/01_create_vw_customer_activity.sql
psql -h $DB_HOST -U $DB_USER -d $DB_NAME -v ON_ERROR_STOP=1 -f sql/gold/validation/02_data_quality_checks.sql
```

No Gold script drops the schema or tables, so the commands are safe to re-run.

### 5. Run Tests

```bash
uv run pytest tests/ -v
```

```
======================== 60 passed in 0.27s ========================
```

---

## 🔍 Analytical Use Cases

Once the Gold layer is built, you can run analytical queries like:

**Revenue by Product Category:**
```sql
SELECT dp.category,
       SUM(fs.sale_price)  AS total_revenue,
       SUM(fs.profit)      AS total_profit,
       COUNT(*)             AS items_sold
FROM   gold.fact_sales fs
JOIN   gold.dim_product dp ON dp.product_key = fs.product_key
GROUP  BY dp.category
ORDER  BY total_revenue DESC;
```

**Monthly Sales Trend:**
```sql
SELECT dd.year, dd.month, dd.month_name,
       SUM(fs.sale_price)  AS revenue,
       COUNT(DISTINCT fs.order_id) AS orders
FROM   gold.fact_sales fs
JOIN   gold.dim_date dd ON dd.date_key = fs.order_date_key
GROUP  BY dd.year, dd.month, dd.month_name
ORDER  BY dd.year, dd.month;
```

**Customer Segmentation by Recency:**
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

**Top Traffic Sources by Conversion:**
```sql
SELECT dep.traffic_source,
       COUNT(*)                                    AS total_events,
       COUNT(CASE WHEN dep.event_type = 'purchase' THEN 1 END) AS purchases
FROM   gold.fact_events fe
JOIN   gold.dim_event_profile dep ON dep.event_profile_key = fe.event_profile_key
GROUP  BY dep.traffic_source
ORDER  BY purchases DESC;
```

---

## 🗺️ Roadmap

- [ ] **Airflow Orchestration** — Wrap the existing Extract, Transform, and Load functions in a DAG
- [ ] **Retire Legacy Notebooks** — Keep the Python transformation modules as the single source of truth
- [ ] **Incremental Gold Layer** — Replace full rebuild with merge/upsert patterns
- [ ] **Data Quality Gates** — Fail the pipeline automatically on validation errors
- [ ] **CI/CD Integration** — Run tests automatically on push
- [ ] **Dashboard Layer** — Connect BI tools (Metabase / Power BI) to Gold schema

---

## 👤 Author

**Amr Etman**

- GitHub: [@amretman77](https://github.com/amretman77)
- Email: amretman12132@gmail.com

Built as part of the **Digital Egypt Pioneers Initiative (DEPI)** — Data Engineering Track.

---

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a pull request.

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/my-feature`)
3. Commit your changes (`git commit -m 'Add my feature'`)
4. Push to the branch (`git push origin feature/my-feature`)
5. Open a Pull Request

---

<p align="center">
  <sub>⭐ If you found this project helpful, please consider giving it a star!</sub>
</p>

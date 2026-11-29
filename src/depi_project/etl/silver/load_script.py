"""Full-refresh loader for cleaned Parquet files in the Silver schema."""

import sys
from pathlib import Path

import pandas as pd
from sqlalchemy import MetaData, Table, delete, inspect

# =====================================================
# Project Paths
# =====================================================

PROJECT_ROOT = Path(__file__).resolve().parents[3]
SRC_PATH = PROJECT_ROOT / "src"

sys.path.insert(0, str(SRC_PATH))


# =====================================================
# Database Connection
# =====================================================

from depi_project.dbconnection.connection import get_engine

# =====================================================
# Configuration
# =====================================================

PARQUET_DIR = PROJECT_ROOT / "cleaned_data"
SCHEMA = "silver"

# The DDL in sql/silver/create/schema.sql is the source of truth for these keys.
DEFAULT_PRIMARY_KEY = "id"
TABLE_PRIMARY_KEYS = {
    "orders": "order_id",
    "customer_activity": "user_id",
}
SILVER_TABLES = (
    "customer_activity",
    "customer_reviews",
    "distribution_centers",
    "events",
    "inventory_items",
    "order_items",
    "orders",
    "products",
    "users",
)

EXCLUDED_FILES = {"temp.parquet"}
CHUNK_SIZE = 10_000
MAX_POSTGRES_PARAMETERS = 65_535


def get_primary_key(table_name):
    """Return the primary-key column used to validate and deduplicate a table."""

    return TABLE_PRIMARY_KEYS.get(table_name, DEFAULT_PRIMARY_KEY)


def get_sql_chunk_size(column_count):
    """Keep multi-row inserts within PostgreSQL's statement parameter limit."""

    if column_count < 1:
        return CHUNK_SIZE
    return max(1, min(CHUNK_SIZE, MAX_POSTGRES_PARAMETERS // column_count))


def load_full_refresh_file(engine, file):
    """Replace a Silver table with the complete contents of one Parquet file.

    Deletion and insertion use one transaction. If insertion fails, the
    transaction rolls back and the previously loaded table remains intact.
    Duplicate primary keys in a Parquet batch keep their last row.
    """

    table_name = file.stem
    primary_key = get_primary_key(table_name)

    print(f"\nProcessing (full refresh): {SCHEMA}.{table_name}")

    df = pd.read_parquet(file)

    if primary_key not in df.columns:
        raise ValueError(f"Missing primary key '{primary_key}' in {file.name}")

    if df[primary_key].isna().any():
        raise ValueError(f"Null IDs found in {file.name}")

    df = df.drop_duplicates(subset=[primary_key], keep="last")
    print(f"Rows to load: {len(df):,}")

    with engine.begin() as conn:
        if inspect(conn).has_table(table_name, schema=SCHEMA):
            table = Table(
                table_name,
                MetaData(),
                schema=SCHEMA,
                autoload_with=conn,
            )
            conn.execute(delete(table))

        if not df.empty:
            df.to_sql(
                name=table_name,
                con=conn,
                schema=SCHEMA,
                if_exists="append",
                index=False,
                chunksize=get_sql_chunk_size(len(df.columns)),
                method="multi",
            )

    if df.empty:
        print("No data found; existing table cleared.")
        return

    print(f"Successfully refreshed {SCHEMA}.{table_name} | Rows: {len(df):,}")


def load_parquet_to_silver():
    """Full-refresh each cleaned Parquet table into Silver."""

    engine = get_engine()

    if not PARQUET_DIR.exists():
        raise FileNotFoundError(f"Parquet directory not found: {PARQUET_DIR}")

    parquet_files = sorted(
        PARQUET_DIR.glob("*.parquet"),
        key=lambda file: (file.name == "customer_reviews.parquet", file.name),
    )

    available_files = {file.name for file in parquet_files}
    missing_files = [
        f"{table}.parquet"
        for table in SILVER_TABLES
        if f"{table}.parquet" not in available_files
    ]
    if missing_files:
        missing_list = ", ".join(missing_files)
        raise FileNotFoundError(f"Missing Silver Parquet files: {missing_list}")

    print("=" * 60)
    print("Starting Silver Full Refresh Loading")
    print("=" * 60)

    for file in parquet_files:
        if file.name in EXCLUDED_FILES:
            print(f"Skipping: {file.name}")
            continue

        try:
            load_full_refresh_file(engine, file)
        except Exception as error:
            print(f"Failed to load {file.name}")
            print(f"Error: {error}")
            raise

    print("\n" + "=" * 60)
    print("Silver Full Refresh Loading Completed!")
    print("=" * 60)


if __name__ == "__main__":
    load_parquet_to_silver()

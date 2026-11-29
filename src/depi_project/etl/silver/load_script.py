"""
Silver Layer Incremental Data Loader
=====================================

Responsibilities:
    - Read cleaned Parquet files.
    - Load only new records into PostgreSQL Silver schema.
    - Track the last loaded ID for each table.
    - Use transactional loading.
    - Reuse the existing SQLAlchemy engine.
    - Exclude temporary files.
"""

import sys
from pathlib import Path

import pandas as pd
from sqlalchemy import inspect, text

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

WATERMARK_TABLE = "etl_watermarks"

DEFAULT_PRIMARY_KEY = "id"

# Silver tables whose natural primary key is not called "id".  The DDL in
# sql/silver/create/schema.sql is the source of truth for these names.
TABLE_PRIMARY_KEYS = {
    "orders": "order_id",
    "customer_activity": "user_id",
}

# Kept for backwards compatibility with code that imported PRIMARY_KEY.
PRIMARY_KEY = DEFAULT_PRIMARY_KEY

EXCLUDED_FILES = {"temp.parquet"}

# Derived snapshot tables that cannot use a monotonically increasing watermark.
# They are refreshed in full on every run instead of being skipped.
NO_WATERMARK_FILES = {"customer_activity.parquet"}

CHUNK_SIZE = 10_000
MAX_POSTGRES_PARAMETERS = 65_535


def get_sql_chunk_size(column_count):
    """Bound multi-row inserts by PostgreSQL's per-statement parameter limit."""

    if column_count < 1:
        return CHUNK_SIZE
    return max(1, min(CHUNK_SIZE, MAX_POSTGRES_PARAMETERS // column_count))


def get_primary_key(table_name):
    """Return the primary-key column used by a Silver table."""

    return TABLE_PRIMARY_KEYS.get(table_name, DEFAULT_PRIMARY_KEY)


# =====================================================
# Watermark Setup
# =====================================================


def create_watermark_table(engine):

    with engine.begin() as conn:
        conn.execute(
            text(f"""
                CREATE TABLE IF NOT EXISTS {SCHEMA}.{WATERMARK_TABLE} (
                    table_name VARCHAR(255) PRIMARY KEY,
                    last_id BIGINT,
                    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
        )


# =====================================================
# Get Last Loaded ID
# =====================================================


def get_last_loaded_id(conn, table_name):

    primary_key = get_primary_key(table_name)

    result = conn.execute(
        text(f"""
            SELECT last_id
            FROM {SCHEMA}.{WATERMARK_TABLE}
            WHERE table_name = :table_name
        """),
        {"table_name": table_name},
    ).scalar_one_or_none()

    if result is not None:
        return int(result)

    # First run: check existing Silver table.  The key is stored as TEXT in
    # Silver, so cast it to BIGINT; a plain MAX() would sort lexicographically
    # ("99" > "100") and the watermark is numeric.
    table_exists = inspect(conn).has_table(table_name, schema=SCHEMA)

    if table_exists:
        result = conn.execute(
            text(f"""
                SELECT MAX(CAST("{primary_key}" AS BIGINT))
                FROM {SCHEMA}."{table_name}"
            """)
        ).scalar()

        if result is not None:
            return int(result)

    return None


# =====================================================
# Update Watermark
# =====================================================


def update_watermark(conn, table_name, last_id):

    conn.execute(
        text(f"""
            INSERT INTO {SCHEMA}.{WATERMARK_TABLE}
                (table_name, last_id, updated_at)

            VALUES
                (:table_name, :last_id, CURRENT_TIMESTAMP)

            ON CONFLICT (table_name)

            DO UPDATE SET
                last_id = EXCLUDED.last_id,
                updated_at = CURRENT_TIMESTAMP
        """),
        {"table_name": table_name, "last_id": int(last_id)},
    )


# =====================================================
# Incremental Load
# =====================================================


def load_incremental_file(engine, file):

    table_name = file.stem
    primary_key = get_primary_key(table_name)

    print(f"\nProcessing: {SCHEMA}.{table_name}")

    # Read Parquet
    df = pd.read_parquet(file)

    if primary_key not in df.columns:
        raise ValueError(
            f"Missing primary key '{primary_key}' in {file.name}"
        )

    # Watermarks are BIGINT, so the key must be numeric.  Keep the original
    # TEXT values for the database and use a temporary numeric column only for
    # comparison and ordering; this preserves IDs exactly as exported.
    numeric_keys = pd.to_numeric(df[primary_key], errors="raise")

    if numeric_keys.isna().any():
        raise ValueError(f"Null IDs found in {file.name}")

    df = df.assign(_etl_key=numeric_keys)

    # Remove duplicate IDs inside the incoming batch
    df = df.drop_duplicates(subset=[primary_key], keep="last")

    print(f"Total rows in Parquet: {len(df):,}")

    if df.empty:
        print("No data found.")
        return

    # Transaction: data + watermark
    with engine.begin() as conn:
        last_id = get_last_loaded_id(conn, table_name)

        print(f"Last loaded ID: {last_id}")

        # Select only new records
        if last_id is None:
            new_df = df

        else:
            new_df = df[df["_etl_key"] > last_id]

        if new_df.empty:
            print("No new records. Skipping load.")
            return

        new_df = new_df.sort_values("_etl_key")

        new_last_id = int(new_df["_etl_key"].max())

        print(f"New rows: {len(new_df):,}")
        print(f"New watermark: {new_last_id}")

        # Never leak the temporary ordering column into Silver.
        new_df = new_df.drop(columns="_etl_key")

        # Load new records
        new_df.to_sql(
            name=table_name,
            con=conn,
            schema=SCHEMA,
            if_exists="append",
            index=False,
            chunksize=get_sql_chunk_size(len(new_df.columns)),
            method="multi",
        )

        # Update watermark in same transaction
        update_watermark(conn, table_name, new_last_id)

    print(f"Successfully loaded {SCHEMA}.{table_name} | New rows: {len(new_df):,}")


# =====================================================
# Full Refresh (derived snapshot tables)
# =====================================================


def load_full_refresh_file(engine, file):
    """Replace a derived Silver table that has no usable watermark key.

    ``customer_activity`` is a snapshot derived from orders/users, so an
    incremental "id greater than the last one" rule does not apply.  Refreshing
    it in a single transaction keeps Silver consistent with the Parquet export.
    """

    table_name = file.stem
    primary_key = get_primary_key(table_name)

    print(f"\nProcessing (full refresh): {SCHEMA}.{table_name}")

    df = pd.read_parquet(file)

    if primary_key not in df.columns:
        raise ValueError(
            f"Missing primary key '{primary_key}' in {file.name}"
        )

    if df[primary_key].isna().any():
        raise ValueError(f"Null IDs found in {file.name}")

    df = df.drop_duplicates(subset=[primary_key], keep="last")

    print(f"Total rows in Parquet: {len(df):,}")

    with engine.begin() as conn:
        if inspect(conn).has_table(table_name, schema=SCHEMA):
            conn.execute(text(f'DELETE FROM {SCHEMA}."{table_name}"'))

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


# =====================================================
# Main Loader
# =====================================================


def load_parquet_to_silver():

    engine = get_engine()

    if not PARQUET_DIR.exists():
        raise FileNotFoundError(f"Parquet directory not found: {PARQUET_DIR}")

    parquet_files = sorted(
        PARQUET_DIR.glob("*.parquet"),
        key=lambda file: (file.name == "customer_reviews.parquet", file.name),
    )

    if not parquet_files:
        print("No Parquet files found.")
        return

    print("=" * 60)
    print("Starting Silver Incremental Loading")
    print("=" * 60)

    # Create tracking table
    create_watermark_table(engine)

    for file in parquet_files:
        if file.name in EXCLUDED_FILES:
            print(f"Skipping: {file.name}")
            continue

        try:
            if file.name in NO_WATERMARK_FILES:
                load_full_refresh_file(engine, file)
            else:
                load_incremental_file(engine, file)

        except Exception as e:
            print(f"Failed to load {file.name}")
            print(f"Error: {e}")

            raise

    print("\n" + "=" * 60)
    print("Silver Incremental Loading Completed!")
    print("=" * 60)


# =====================================================
# Main
# =====================================================

if __name__ == "__main__":
    load_parquet_to_silver()

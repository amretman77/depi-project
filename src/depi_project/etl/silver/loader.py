"""Silver layer loader (Full Refresh).

The Silver dataset is static, so every run replaces the existing rows of each
table instead of loading only new records. Tables themselves are never dropped,
which preserves their structure, indexes, and constraints.
"""

import pandas as pd
from sqlalchemy import text

from depi_project.dbconnection.connection import get_engine

SCHEMA = "silver"

PRIMARY_KEYS = {
    "distribution_centers": "id",
    "users": "id",
    "products": "id",
    "inventory_items": "id",
    "orders": "order_id",
    "order_items": "id",
    "events": "id",
}

LOAD_ORDER = [
    "distribution_centers",
    "users",
    "products",
    "inventory_items",
    "orders",
    "order_items",
    "events",
]


def _prepare_dataframe(table, df):
    """Remove duplicate primary keys, keeping the last row."""
    pk = PRIMARY_KEYS[table]
    return df.drop_duplicates(subset=pk, keep="last")


def _delete_rows(conn, table):
    """Remove all existing rows without dropping the table."""
    conn.execute(text(f'DELETE FROM "{SCHEMA}"."{table}"'))


def _insert_rows(conn, table, df):
    """Insert the cleaned DataFrame into an existing Silver table."""
    if df.empty:
        return

    df.to_sql(
        table,
        conn,
        schema=SCHEMA,
        if_exists="append",
        index=False,
        chunksize=10_000,
        method="multi",
    )


def _refresh_table(conn, table, df):
    """Delete and reinsert one table inside the caller's transaction."""
    _delete_rows(conn, table)
    _insert_rows(conn, table, df)


def load_to_silver(table, df):
    """Replace all rows in one Silver table with the cleaned DataFrame."""
    df = _prepare_dataframe(table, df)

    engine = get_engine()
    with engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"))
        _refresh_table(conn, table, df)

    print(f"{table}: loaded {len(df):,} rows (full refresh)")
    return len(df)


def load_all(clean_dfs):
    """Refresh every Silver table atomically.

    Deletes run in reverse LOAD_ORDER so child tables are cleared before their
    parents. Inserts then run in LOAD_ORDER. All work happens in one
    transaction, so a failure rolls back the whole refresh.
    """
    prepared = {
        table: _prepare_dataframe(table, clean_dfs[table]) for table in LOAD_ORDER
    }

    engine = get_engine()
    with engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"))

        # Silver has no foreign keys today; reverse order stays safe if they
        # are added later.
        for table in reversed(LOAD_ORDER):
            _delete_rows(conn, table)

        for table in LOAD_ORDER:
            _insert_rows(conn, table, prepared[table])

    for table in LOAD_ORDER:
        print(f"{table}: loaded {len(prepared[table]):,} rows (full refresh)")

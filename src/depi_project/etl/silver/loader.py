import pandas as pd
from sqlalchemy import inspect, text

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


def load_to_silver(table, df):
    pk = PRIMARY_KEYS[table]
    df = df.drop_duplicates(subset=pk, keep="last")

    engine = get_engine()
    with engine.begin() as conn:
        conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"))

        if inspect(conn).has_table(table, schema=SCHEMA):
            last_id = conn.execute(
                text(f"SELECT MAX(CAST({pk} AS BIGINT)) FROM {SCHEMA}.{table}")
            ).scalar()
        else:
            last_id = None

        if last_id is not None:
            df = df[pd.to_numeric(df[pk]) > last_id]

        if df.empty:
            print(f"{table}: no new rows")
            return 0

        df.to_sql(
            table,
            conn,
            schema=SCHEMA,
            if_exists="append",
            index=False,
            chunksize=10_000,
            method="multi",
        )

    print(f"{table}: loaded {len(df):,} rows")
    return len(df)


def load_all(clean_dfs):
    for table in LOAD_ORDER:
        load_to_silver(table, clean_dfs[table])

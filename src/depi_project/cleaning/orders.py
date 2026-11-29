"""Clean the ``bronze.orders`` table.

Refactored from ``notebooks/orders.ipynb`` as a behavior-preserving Python module.
Processing steps, validation calls, and the Parquet export are kept in the same
order as the notebook.

NOTE: The notebook contains ``import numpy as pd`` after ``import pandas as pd``.
This module preserves that line verbatim (the ``pd`` name ends up bound to numpy)
because the notebook does not use ``pd`` afterwards. See the refactoring report
for details on this pre-existing inconsistency.
"""

from pathlib import Path

from depi_project.etl.bronze.loader import load_table
from depi_project.cleaning.check import *  # noqa: F401,F403
import pandas as pd  # noqa: F401
import numpy as pd  # noqa: F401,F811  (preserved from the notebook)

PROJECT_ROOT = Path(__file__).resolve().parents[3]
CLEANED_DATA_DIR = PROJECT_ROOT / "cleaned_data"


def run():
    """Execute the orders cleaning pipeline (mirrors the notebook)."""
    # Cell 2: load the bronze table.
    df_orders = load_table("bronze", "orders")

    # Cell 3: exploratory display (bare DataFrame expression in the notebook).
    print(df_orders)

    # Cell 4: categorical validity + information.
    categorical_validity_checks(df_orders)
    get_information(df_orders)

    # Cell 5: missing values + duplicates.
    check_missing_values(df_orders)
    check_duplicates(df_orders)

    # Cell 6: cast id columns to string.
    id_cols = ["order_id", "user_id"]
    df_orders[id_cols] = df_orders[id_cols].astype("string")

    # Cell 7: data types.
    check_data_type(df_orders)

    # Cell 8: exploratory display.
    print(df_orders)

    # Cell 9: drop ingestion and gender columns.
    df_orders = df_orders.drop(columns=["_ingested_at", "gender"])

    # Cell 10: date columns used for validation.
    date_cols = ["created_at", "shipped_at", "delivered_at", "returned_at"]

    # Cell 11: compute invalid date-order masks (validation only; no rows removed).
    df = df_orders

    invalid_created_shipped = (
        df["created_at"].notna()
        & df["shipped_at"].notna()
        & (df["created_at"] > df["shipped_at"])
    )

    invalid_shipped_delivered = (
        df["shipped_at"].notna()
        & df["delivered_at"].notna()
        & (df["shipped_at"] > df["delivered_at"])
    )

    invalid_delivered_returned = (
        df["delivered_at"].notna()
        & df["returned_at"].notna()
        & (df["delivered_at"] > df["returned_at"])
    )

    # Cell 12: display invalid rows (validation only).
    invalid_rows = (
        invalid_created_shipped | invalid_shipped_delivered | invalid_delivered_returned
    )

    print(df_orders.loc[invalid_rows, date_cols])

    # Cell 13: report invalid-row counts.
    print("Created > Shipped:", invalid_created_shipped.sum())
    print("Shipped > Delivered:", invalid_shipped_delivered.sum())
    print("Delivered > Returned:", invalid_delivered_returned.sum())
    print("Total invalid rows:", invalid_rows.sum())

    # Cell 14: export to Parquet.
    df_orders.to_parquet(CLEANED_DATA_DIR / "orders.parquet", index=False)


def main():
    run()


if __name__ == "__main__":
    main()

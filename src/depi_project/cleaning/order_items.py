"""Clean the ``bronze.order_items`` table.

Refactored from ``notebooks/order_items.ipynb`` as a behavior-preserving Python
module. Processing steps, validation calls, and the Parquet export are kept in
the same order as the notebook.
"""

from pathlib import Path

from depi_project.cleaning.check import (
    categorical_validity_checks,
    check_data_type,
    check_duplicates,
    check_missing_values,
    get_information,
)
from depi_project.etl.bronze.loader import load_table

PROJECT_ROOT = Path(__file__).resolve().parents[3]
CLEANED_DATA_DIR = PROJECT_ROOT / "cleaned_data"


def run():
    """Execute the order_items cleaning pipeline (mirrors the notebook)."""
    # Cell 2: load the bronze table.
    df_order_items = load_table("bronze", "order_items")

    # Cell 3: categorical validity + information.
    categorical_validity_checks(df_order_items)
    get_information(df_order_items)

    # Cell 4: missing values + duplicates.
    check_missing_values(df_order_items)
    check_duplicates(df_order_items)

    # Cell 5: cast id columns to string.
    id_cols = ["id", "order_id", "user_id", "product_id", "inventory_item_id"]
    df_order_items[id_cols] = df_order_items[id_cols].astype("string")

    # Cell 6: data types.
    check_data_type(df_order_items)

    # Cell 7: drop ingestion column.
    df_order_items = df_order_items.drop(columns=["_ingested_at"])

    # Cell 8: exploratory display.
    print(df_order_items)

    # Cell 9: round sale_price.
    df_order_items["sale_price"] = df_order_items["sale_price"].round(2)
    print(df_order_items)

    # Cell 10: date columns used for validation.
    date_cols = ["created_at", "shipped_at", "delivered_at", "returned_at"]

    # Cell 11: compute invalid date-order masks (validation only; no rows removed).
    invalid_created_shipped = (
        df_order_items["created_at"].notna()
        & df_order_items["shipped_at"].notna()
        & (df_order_items["created_at"] > df_order_items["shipped_at"])
    )

    invalid_shipped_delivered = (
        df_order_items["shipped_at"].notna()
        & df_order_items["delivered_at"].notna()
        & (df_order_items["shipped_at"] > df_order_items["delivered_at"])
    )

    invalid_delivered_returned = (
        df_order_items["delivered_at"].notna()
        & df_order_items["returned_at"].notna()
        & (df_order_items["delivered_at"] > df_order_items["returned_at"])
    )

    # Cell 12: display invalid rows (validation only).
    invalid_rows = (
        invalid_created_shipped | invalid_shipped_delivered | invalid_delivered_returned
    )

    print(df_order_items.loc[invalid_rows, date_cols])

    # Cell 13: report invalid-row counts.
    print("Created > Shipped:", invalid_created_shipped.sum())
    print("Shipped > Delivered:", invalid_shipped_delivered.sum())
    print("Delivered > Returned:", invalid_delivered_returned.sum())
    print("Total invalid rows:", invalid_rows.sum())

    # Cell 14: drop the date columns.
    df_order_items = df_order_items.drop(
        columns=["created_at", "shipped_at", "delivered_at", "returned_at"]
    )

    # Cell 15: exploratory display.
    print(df_order_items)

    # Cell 16: export to Parquet.
    df_order_items.to_parquet(
        CLEANED_DATA_DIR / "order_items.parquet", index=False
    )


def main():
    run()


if __name__ == "__main__":
    main()

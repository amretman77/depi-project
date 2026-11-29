"""Derive the ``customer_activity`` table from cleaned orders and users.

Refactored from ``notebooks/user_info.ipynb`` as a behavior-preserving Python
module. It reads ``cleaned_data/orders.parquet`` and ``cleaned_data/users.parquet``
and writes ``cleaned_data/customer_activity.parquet``.

NOTE: The notebook also builds a merged ``df_users`` DataFrame but never exports
it; only ``df_order_dates`` is written to Parquet. This module preserves that
behavior exactly. See the refactoring report for details.
"""

from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[3]
CLEANED_DATA_DIR = PROJECT_ROOT / "cleaned_data"


def run():
    """Execute the customer_activity derivation (mirrors the notebook)."""
    # Cell 2: read the cleaned inputs.
    df_orders = pd.read_parquet(CLEANED_DATA_DIR / "orders.parquet")
    df_users = pd.read_parquet(CLEANED_DATA_DIR / "users.parquet")

    # Cell 3: calculate first and last order date for each user.
    df_order_dates = (
        df_orders.groupby("user_id")
        .agg(
            first_order_date=("created_at", "min"),
            last_order_date=("created_at", "max"),
        )
        .reset_index()
    )

    # Get the latest order date overall.
    overall_last_order = df_orders["created_at"].max()

    # Calculate days since last order.
    df_order_dates["days_since_last_order"] = (
        overall_last_order - df_order_dates["last_order_date"]
    ).dt.days

    # Merge with users table.
    df_users = df_users.merge(
        df_order_dates, left_on="id", right_on="user_id", how="left"
    )

    # Drop duplicate user_id column.
    df_users.drop(columns=["user_id"], inplace=True)

    # Cell 4: exploratory display (bare DataFrame expression in the notebook).
    print(df_order_dates)

    # Cell 5: export to Parquet.
    df_order_dates.to_parquet(
        CLEANED_DATA_DIR / "customer_activity.parquet", index=False
    )


def main():
    run()


if __name__ == "__main__":
    main()

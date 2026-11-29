"""Derive the ``customer_activity`` table from cleaned orders.

Refactored from ``notebooks/user_info.ipynb``. The notebook also built a merged
users DataFrame but never exported it, so it is intentionally not built here.
The module reads ``cleaned_data/orders.parquet`` and writes
``cleaned_data/customer_activity.parquet``.
"""

from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[3]
CLEANED_DATA_DIR = PROJECT_ROOT / "cleaned_data"


def run():
    """Execute the customer_activity derivation (mirrors the notebook)."""
    # Cell 2: read the cleaned input.
    df_orders = pd.read_parquet(CLEANED_DATA_DIR / "orders.parquet")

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

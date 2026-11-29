"""Clean the ``bronze.inventory_items`` table.

Refactored from ``notebooks/inventory_items.ipynb`` as a behavior-preserving
Python module. This notebook produces **two** Parquet files:

* ``cleaned_data/inventory_items.parquet`` — the cleaned inventory table.
* ``cleaned_data/temp.parquet`` — a small product-level table derived from it.

Processing steps, validation calls, and both exports are kept in the same order
as the notebook.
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
    """Execute the inventory_items cleaning pipeline (mirrors the notebook)."""
    # Cell 2: load the bronze table.
    df_inventory_items = load_table("bronze", "inventory_items")

    # Cell 3: categorical validity + information.
    categorical_validity_checks(df_inventory_items)
    get_information(df_inventory_items)

    # Cell 4: missing values + duplicates.
    check_missing_values(df_inventory_items)
    check_duplicates(df_inventory_items)

    # Cell 5: cast id columns to string.
    id_cols = ["id", "product_id", "product_distribution_center_id"]
    df_inventory_items[id_cols] = df_inventory_items[id_cols].astype("string")

    # Cell 6: data types.
    check_data_type(df_inventory_items)

    # Cell 7: exploratory display (bare DataFrame expression in the notebook).
    print(df_inventory_items)

    # Cell 8: drop unused columns.
    df_inventory_items = df_inventory_items.drop(
        columns=["product_sku", "_ingested_at"]
    )

    # Cell 9: round monetary columns.
    df_inventory_items[["cost", "product_retail_price"]] = df_inventory_items[
        ["cost", "product_retail_price"]
    ].round(2)

    # Cell 10: exploratory display.
    print(df_inventory_items)

    # Cell 11: exploratory display of product_brand values.
    print(df_inventory_items["product_brand"].unique())

    # Cell 12: replace empty strings with "N/A".
    df_inventory_items = df_inventory_items.replace("", "N/A")

    # Cell 13: categorical validity after replacement.
    categorical_validity_checks(df_inventory_items)

    # Cell 14: exploratory display.
    print(df_inventory_items)

    # Cell 15: compute available count per product.
    df_inventory_items["available"] = (
        df_inventory_items["sold_at"]
        .isna()
        .astype(int)
        .groupby(df_inventory_items["product_id"])
        .transform("sum")
    )

    # Cell 16: exploratory display.
    print(df_inventory_items)

    # Cell 17: export the cleaned inventory table.
    df_inventory_items.to_parquet(
        CLEANED_DATA_DIR / "inventory_items.parquet", index=False
    )

    # Cell 18: derive a small product-level table (temp.parquet).
    product_ids = [
        "10598",
        "11389",
        "11668",
        "11843",
        "12586",
        "13863",
        "13921",
        "15723",
        "15757",
        "1629",
        "16309",
        "16559",
        "16898",
        "21207",
        "21484",
        "23769",
        "24287",
        "24455",
        "25135",
        "25187",
        "27288",
        "27543",
        "27640",
        "755",
        "8600",
        "9482",
    ]

    columns_needed = [
        "product_id",
        "cost",
        "product_category",
        "product_name",
        "product_brand",
        "product_retail_price",
        "product_department",
        "product_distribution_center_id",
    ]

    rename_map = {
        "product_id": "id",
        "product_category": "category",
        "product_name": "name",
        "product_brand": "brand",
        "product_retail_price": "retail_price",
        "product_department": "department",
        "product_distribution_center_id": "distribution_center_id",
    }

    na_tokens = {"n/a", "na", "none", "null", ""}

    string_cols = [
        "id",
        "category",
        "name",
        "brand",
        "department",
        "distribution_center_id",
    ]

    result = (
        df_inventory_items[
            df_inventory_items["product_id"].astype(str).isin(product_ids)
        ][columns_needed]
        .rename(columns=rename_map)
        .drop_duplicates()
        .reset_index(drop=True)
    )

    for col in string_cols:
        s = result[col].astype("string")
        mask_na = s.isna() | s.str.strip().str.lower().isin(na_tokens)
        result[col] = s.where(~mask_na, "unknown")

    # Cell 19: exploratory display.
    print(result)

    # Cell 20: export the derived table.
    result.to_parquet(CLEANED_DATA_DIR / "temp.parquet", index=False)


def main():
    run()


if __name__ == "__main__":
    main()

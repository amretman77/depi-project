"""Clean the ``bronze.products`` table.

Refactored from ``notebooks/products.ipynb`` as a behavior-preserving Python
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
    """Execute the products cleaning pipeline (mirrors the notebook)."""
    # Cell 2: load the bronze table.
    df_products_U = load_table("bronze", "products")

    # Cell 3: exploratory display (bare DataFrame expression in the notebook).
    print(df_products_U)

    # Cell 4: categorical validity + information.
    categorical_validity_checks(df_products_U)
    get_information(df_products_U)

    # Cell 5: missing values + duplicates.
    check_missing_values(df_products_U)
    check_duplicates(df_products_U)

    # Cell 6: cast id columns to string.
    id_cols = ["id", "distribution_center_id"]
    df_products_U[id_cols] = df_products_U[id_cols].astype("string")

    # Cell 7: data types.
    check_data_type(df_products_U)

    # Cell 8: handle missing values and drop unnecessary columns.
    df_products_U["name"] = df_products_U["name"].fillna("Unknown")
    df_products_U["brand"] = df_products_U["brand"].fillna("Unknown")

    df_products_U = df_products_U.drop(columns=["sku", "_ingested_at"], errors="ignore")

    # Cell 9: round monetary columns.
    df_products_U[["cost", "retail_price"]] = df_products_U[
        ["cost", "retail_price"]
    ].round(2)
    df_products = df_products_U

    # Cell 10: exploratory display.
    print(df_products)

    # Cell 11: export to Parquet.
    df_products.to_parquet(CLEANED_DATA_DIR / "products.parquet", index=False)


def main():
    run()


if __name__ == "__main__":
    main()

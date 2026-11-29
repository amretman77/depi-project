"""Clean the ``bronze.distribution_centers`` table.

Refactored from ``notebooks/distribution_centers.ipynb`` as a behavior-preserving
Python module. Processing steps, validation calls, and the Parquet export are
kept in the same order as the notebook.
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
    """Execute the distribution_centers cleaning pipeline (mirrors the notebook)."""
    # Cell 2: load the bronze table.
    df_distribution_centers = load_table("bronze", "distribution_centers")

    # Cell 3: categorical validity + information.
    categorical_validity_checks(df_distribution_centers)
    get_information(df_distribution_centers)

    # Cell 4: cast id to string.
    df_distribution_centers["id"] = df_distribution_centers["id"].astype("string")

    # Cell 5: missing values + duplicates.
    check_missing_values(df_distribution_centers)
    check_duplicates(df_distribution_centers)

    # Cell 6: data types.
    check_data_type(df_distribution_centers)

    # Cell 7: exploratory display (bare DataFrame expression in the notebook).
    print(df_distribution_centers)

    # Cell 8: drop unused columns.
    df_distribution_centers = df_distribution_centers.drop(
        columns=["latitude", "longitude", "_ingested_at"]
    )

    # Cell 9: exploratory display.
    print(df_distribution_centers)

    # Cell 10: export to Parquet.
    df_distribution_centers.to_parquet(
        CLEANED_DATA_DIR / "distribution_centers.parquet", index=False
    )


def main():
    run()


if __name__ == "__main__":
    main()

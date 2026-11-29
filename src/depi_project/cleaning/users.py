"""Clean the ``bronze.users`` table.

Refactored from ``notebooks/users.ipynb`` as a behavior-preserving Python module.
Processing steps, validation calls, and the Parquet export are kept in the same
order as the notebook.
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
    """Execute the users cleaning pipeline (mirrors the notebook)."""
    # Cell 2: load the bronze table.
    df_users_U = load_table("bronze", "users")

    # Cell 3: exploratory display (bare DataFrame expression in the notebook).
    print(df_users_U)

    # Cell 4: categorical validity + information.
    categorical_validity_checks(df_users_U)
    get_information(df_users_U)

    # Cell 5: missing values + duplicates.
    check_missing_values(df_users_U)
    check_duplicates(df_users_U)

    # Cell 6: cast id to string.
    df_users_U["id"] = df_users_U["id"].astype("string")

    # Cell 7: data types.
    check_data_type(df_users_U)

    # Cell 8: build full_name.
    df_users_U["full_name"] = df_users_U["first_name"] + " " + df_users_U["last_name"]

    # Cell 9: exploratory display.
    print(df_users_U)

    # Cell 10: drop unused columns.
    df_users_U_cleaned = df_users_U.drop(
        columns=["longitude", "latitude", "_ingested_at", "first_name", "last_name"]
    )

    # Cell 11: exploratory display.
    print(df_users_U_cleaned)

    # Cell 12: move full_name to the second column position.
    df_users = df_users_U_cleaned.copy()

    col = df_users.pop("full_name")
    df_users.insert(1, "full_name", col)

    print(df_users.head())

    # Cell 13: exploratory display.
    print(df_users)

    # Cells 14-16 were empty in the notebook.

    # Cell 17: export to Parquet.
    df_users.to_parquet(CLEANED_DATA_DIR / "users.parquet", index=False)

    # Cell 18 (commented out in the notebook):
    # result = duckdb.query("""
    #    FROM df_users
    # """).df()

    # Cell 19 (commented out in the notebook):
    # pd.read_parquet("../data/users.parquet")


def main():
    run()


if __name__ == "__main__":
    main()

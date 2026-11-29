"""Clean the ``bronze.events`` table.

Refactored from ``notebooks/events.ipynb`` as a behavior-preserving Python module.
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
    """Execute the events cleaning pipeline (mirrors the notebook)."""
    # Cell 2: load the bronze table.
    df_events = load_table("bronze", "events")

    # Cell 3: cast id to string.
    df_events["id"] = df_events["id"].astype("string")

    # Cell 4: categorical validity + information.
    categorical_validity_checks(df_events)
    get_information(df_events)

    # Cell 5: missing values + duplicates.
    check_missing_values(df_events)
    check_duplicates(df_events)

    # Cell 6: data types.
    check_data_type(df_events)

    # Cell 7: exploratory display (bare DataFrame expression in the notebook).
    print(df_events)

    # Cell 8: cast user_id to nullable Int64 then string.
    df_events["user_id"] = df_events["user_id"].astype("Int64").astype("string")

    # Cell 9: exploratory display.
    print(df_events)

    # Cell 10: derive user_type from user_id presence.
    df_events["user_type"] = "registered"

    df_events.loc[df_events["user_id"].isna(), "user_type"] = "guest"

    # Cell 11: exploratory display.
    print(df_events)

    # Cell 12: drop ingestion column.
    df_events = df_events.drop(columns="_ingested_at")

    # Cell 13: exploratory display.
    print(df_events)

    # Cell 14: export to Parquet.
    df_events.to_parquet(CLEANED_DATA_DIR / "events.parquet", index=False)


def main():
    run()


if __name__ == "__main__":
    main()

from depi_project.etl.bronze.loader import load_table
from depi_project.etl.silver.loader import load_to_silver

TABLE = "users"
SCHEMA = "bronze"


def read_raw_users():
    return load_table(SCHEMA, TABLE)


def clean_users(df):
    df["id"] = df["id"].astype("string")

    df["full_name"] = df["first_name"] + " " + df["last_name"]

    df = df.drop(
        columns=[
            "longitude",
            "latitude",
            "_ingested_at",
            "first_name",
            "last_name",
        ]
    )

    df_users = df.copy()

    col = df_users.pop("full_name")
    df_users.insert(1, "full_name", col)

    return df_users


def run():
    df = read_raw_users()
    cleaned = clean_users(df)
    load_to_silver(TABLE, cleaned)


if __name__ == "__main__":
    run()

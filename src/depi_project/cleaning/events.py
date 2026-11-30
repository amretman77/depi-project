from depi_project.etl.bronze.loader import load_table
from depi_project.etl.silver.loader import load_to_silver

TABLE = "events"
SCHEMA = "bronze"


def read_raw_events():
    return load_table(SCHEMA, TABLE)


def clean_events(df):
    df["id"] = df["id"].astype("string")

    df["user_id"] = df["user_id"].astype("Int64").astype("string")

    df["user_type"] = "registered"

    df.loc[df["user_id"].isna(), "user_type"] = "guest"

    df = df.drop(columns="_ingested_at")

    return df


def run():
    df = read_raw_events()
    cleaned = clean_events(df)
    load_to_silver(TABLE, cleaned)


if __name__ == "__main__":
    run()

from depi_project.etl.bronze.loader import load_table
from depi_project.etl.silver.loader import load_to_silver

TABLE = "distribution_centers"
SCHEMA = "bronze"


def read_raw_distribution_centers():
    return load_table(SCHEMA, TABLE)


def clean_distribution_centers(df):
    df["id"] = df["id"].astype("string")

    df = df.drop(columns=["latitude", "longitude", "_ingested_at"])

    return df


def run():
    df = read_raw_distribution_centers()
    cleaned = clean_distribution_centers(df)
    load_to_silver(TABLE, cleaned)


if __name__ == "__main__":
    run()

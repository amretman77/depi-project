from depi_project.etl.bronze.loader import load_table
from depi_project.etl.silver.loader import load_to_silver

TABLE = "products"
SCHEMA = "bronze"


def read_raw_products():
    return load_table(SCHEMA, TABLE)


def clean_products(df):
    id_cols = ["id", "distribution_center_id"]
    df[id_cols] = df[id_cols].astype("string")

    df["name"] = df["name"].fillna("Unknown")
    df["brand"] = df["brand"].fillna("Unknown")

    df = df.drop(columns=["sku", "_ingested_at"], errors="ignore")

    df[["cost", "retail_price"]] = df[["cost", "retail_price"]].round(2)

    return df


def run():
    df = read_raw_products()
    cleaned = clean_products(df)
    load_to_silver(TABLE, cleaned)


if __name__ == "__main__":
    run()

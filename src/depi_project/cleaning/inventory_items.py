from depi_project.etl.bronze.loader import load_table
from depi_project.etl.silver.loader import load_to_silver

TABLE = "inventory_items"
SCHEMA = "bronze"


def read_raw_inventory_items():
    return load_table(SCHEMA, TABLE)


def clean_inventory_items(df):
    id_cols = ["id", "product_id", "product_distribution_center_id"]
    df[id_cols] = df[id_cols].astype("string")

    df = df.drop(columns=["product_sku", "_ingested_at"])

    df[["cost", "product_retail_price"]] = df[
        ["cost", "product_retail_price"]
    ].round(2)

    df = df.replace("", "N/A")

    df["available"] = (
        df["sold_at"]
        .isna()
        .astype(int)
        .groupby(df["product_id"])
        .transform("sum")
    )

    return df


def run():
    df = read_raw_inventory_items()
    cleaned = clean_inventory_items(df)
    load_to_silver(TABLE, cleaned)


if __name__ == "__main__":
    run()

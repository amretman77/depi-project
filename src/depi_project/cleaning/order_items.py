from depi_project.etl.bronze.loader import load_table
from depi_project.etl.silver.loader import load_to_silver

TABLE = "order_items"
SCHEMA = "bronze"


def read_raw_order_items():
    return load_table(SCHEMA, TABLE)


def clean_order_items(df):
    id_cols = ["id", "order_id", "user_id", "product_id", "inventory_item_id"]
    df[id_cols] = df[id_cols].astype("string")

    df = df.drop(columns=["_ingested_at"])

    df["sale_price"] = df["sale_price"].round(2)

    date_cols = ["created_at", "shipped_at", "delivered_at", "returned_at"]

    invalid_created_shipped = (
        df["created_at"].notna()
        & df["shipped_at"].notna()
        & (df["created_at"] > df["shipped_at"])
    )

    invalid_shipped_delivered = (
        df["shipped_at"].notna()
        & df["delivered_at"].notna()
        & (df["shipped_at"] > df["delivered_at"])
    )

    invalid_delivered_returned = (
        df["delivered_at"].notna()
        & df["returned_at"].notna()
        & (df["delivered_at"] > df["returned_at"])
    )

    invalid_rows = (
        invalid_created_shipped
        | invalid_shipped_delivered
        | invalid_delivered_returned
    )

    df.drop(
        columns=["created_at", "shipped_at", "delivered_at", "returned_at"],
        inplace=True,
    )

    return df


def run():
    df = read_raw_order_items()
    cleaned = clean_order_items(df)
    load_to_silver(TABLE, cleaned)


if __name__ == "__main__":
    run()

from depi_project.etl.bronze.loader import load_table
from depi_project.etl.silver.loader import load_to_silver

TABLE = "orders"
SCHEMA = "bronze"


def read_raw_orders():
    return load_table(SCHEMA, TABLE)


def clean_orders(df):
    id_cols = ["order_id", "user_id"]
    df[id_cols] = df[id_cols].astype("string")

    df = df.drop(columns=["_ingested_at", "gender"])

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

    return df


def run():
    df = read_raw_orders()
    cleaned = clean_orders(df)
    load_to_silver(TABLE, cleaned)


if __name__ == "__main__":
    run()

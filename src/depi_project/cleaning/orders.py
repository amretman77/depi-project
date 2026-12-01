"""Transformations for the orders table."""


def clean_orders(df):
    """Clean order data and return the transformed DataFrame."""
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

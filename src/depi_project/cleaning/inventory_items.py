"""Transformations for the inventory_items table."""


def clean_inventory_items(df):
    """Clean inventory item data and return the transformed DataFrame."""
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

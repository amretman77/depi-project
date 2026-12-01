"""Transformations for the products table."""


def clean_products(df):
    """Clean product data and return the transformed DataFrame."""
    id_cols = ["id", "distribution_center_id"]
    df[id_cols] = df[id_cols].astype("string")

    df["name"] = df["name"].fillna("Unknown")
    df["brand"] = df["brand"].fillna("Unknown")

    df = df.drop(columns=["sku", "_ingested_at"], errors="ignore")

    df[["cost", "retail_price"]] = df[["cost", "retail_price"]].round(2)

    return df

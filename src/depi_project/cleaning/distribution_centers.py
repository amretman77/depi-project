"""Transformations for the distribution_centers table."""


def clean_distribution_centers(df):
    """Clean distribution center data and return the transformed DataFrame."""
    df["id"] = df["id"].astype("string")

    df = df.drop(columns=["latitude", "longitude", "_ingested_at"])

    return df

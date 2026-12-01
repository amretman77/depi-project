"""Transformations for the events table."""


def clean_events(df):
    """Clean event data and return the transformed DataFrame."""
    df["id"] = df["id"].astype("string")

    df["user_id"] = df["user_id"].astype("Int64").astype("string")

    df["user_type"] = "registered"

    df.loc[df["user_id"].isna(), "user_type"] = "guest"

    df = df.drop(columns="_ingested_at")

    return df

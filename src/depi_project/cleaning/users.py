"""Transformations for the users table."""


def clean_users(df):
    """Clean user data and return the transformed DataFrame."""
    df["id"] = df["id"].astype("string")

    df["full_name"] = df["first_name"] + " " + df["last_name"]

    df = df.drop(
        columns=[
            "longitude",
            "latitude",
            "_ingested_at",
            "first_name",
            "last_name",
        ]
    )

    df_users = df.copy()

    col = df_users.pop("full_name")
    df_users.insert(1, "full_name", col)

    return df_users

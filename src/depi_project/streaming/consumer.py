import json
from typing import Any

import pandas as pd
from kafka import KafkaConsumer
from sqlalchemy import text

from depi_project.dbconnection.connection import get_engine
from depi_project.streaming.common import (
    AGG,
    BOOTSTRAP,
    STATE,
    TOPIC,
    ensure_objects,
)


def build_upsert_agg_sql(target_table: str = AGG):
    """Build an idempotent hourly upsert SQL statement for the target aggregate table."""
    return text(f"""
        INSERT INTO {target_table}
            (date_key, hour, event_profile_key, event_count)
        VALUES
            (:date_key, :hour, :event_profile_key, :event_count)
        ON CONFLICT (date_key, hour, event_profile_key)
        DO UPDATE SET
            event_count = {target_table}.event_count + EXCLUDED.event_count
    """)


UPSERT_AGG = build_upsert_agg_sql(AGG)

UPSERT_OFFSET = text(f"""
    INSERT INTO {STATE} (name, last_offset)
    VALUES ('consumer', :off)
    ON CONFLICT (name)
    DO UPDATE SET last_offset = EXCLUDED.last_offset
""")


def get_last_offset(engine, state_name: str = "consumer"):
    with engine.connect() as conn:
        row = conn.execute(
            text(f"SELECT last_offset FROM {STATE} WHERE name = :name"),
            {"name": state_name},
        ).first()

    return row[0] if row and row[0] is not None else -1


def load_gold_dimensions(engine) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Load gold.dim_date and gold.dim_event_profile lookup tables."""
    with engine.connect() as conn:
        dim_date = pd.read_sql(
            text("SELECT date_key, full_date FROM gold.dim_date"),
            conn,
        )
        dim_profile = pd.read_sql(
            text("""
                SELECT
                    event_profile_key,
                    event_type,
                    browser,
                    traffic_source
                FROM gold.dim_event_profile
            """),
            conn,
        )
    return dim_date, dim_profile


def transform_events_to_hourly_rows(
    values: list[dict[str, Any]],
    dim_date: pd.DataFrame,
    dim_profile: pd.DataFrame,
) -> list[dict[str, int]]:
    """Validate event records against Gold dimensions and aggregate hourly counts."""
    if not values:
        return []

    df = pd.DataFrame(values)
    for col in ("event_type", "browser", "traffic_source"):
        if col not in df.columns:
            df[col] = "Unknown"
        df[col] = df[col].fillna("Unknown")

    # Convert timestamps to UTC
    df["created_at"] = pd.to_datetime(df["created_at"], utc=True)
    df["event_date"] = df["created_at"].dt.date
    df["hour"] = df["created_at"].dt.hour

    # Match events with date dimension
    df = df.merge(
        dim_date,
        left_on="event_date",
        right_on="full_date",
        how="left",
        validate="many_to_one",
    )

    # Match events with event profile dimension
    df = df.merge(
        dim_profile,
        on=["event_type", "browser", "traffic_source"],
        how="left",
        validate="many_to_one",
        suffixes=("", "_dim"),
    )

    # Never silently discard unmatched records
    if df["date_key"].isna().any():
        raise ValueError("Some events have no matching date_key")

    if df["event_profile_key"].isna().any():
        raise ValueError("Some events have no matching event_profile_key")

    agg = (
        df.groupby(["date_key", "hour", "event_profile_key"])
        .size()
        .reset_index(name="event_count")
    )

    return [
        {
            "date_key": int(r.date_key),
            "hour": int(r.hour),
            "event_profile_key": int(r.event_profile_key),
            "event_count": int(r.event_count),
        }
        for r in agg.itertuples()
    ]


def upsert_hourly_aggregates(conn, rows: list[dict[str, int]], target_table: str = AGG) -> None:
    """Persist aggregated hourly event counts into the target table."""
    if not rows:
        return
    conn.execute(build_upsert_agg_sql(target_table), rows)


def main():
    engine = get_engine()
    ensure_objects(engine)

    last_offset = get_last_offset(engine, "consumer")

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id="depi-events-hourly",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=10_000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )

    messages = [(m.offset, m.value) for m in consumer]
    new = [(offset, value) for offset, value in messages if offset > last_offset]

    if not new:
        consumer.close()
        print("consumer: nothing new to process")
        return

    dim_date, dim_profile = load_gold_dimensions(engine)
    rows = transform_events_to_hourly_rows(
        [value for _, value in new],
        dim_date=dim_date,
        dim_profile=dim_profile,
    )

    max_offset = max(offset for offset, _ in new)

    # Save aggregation and offset atomically
    with engine.begin() as conn:
        upsert_hourly_aggregates(conn, rows, target_table=AGG)
        conn.execute(UPSERT_OFFSET, {"off": max_offset})

    # Commit Kafka offsets only after database transaction succeeds
    consumer.commit()
    consumer.close()

    print(
        f"consumer: processed {len(new):,} events " f"into {len(rows):,} hourly groups"
    )


if __name__ == "__main__":
    main()

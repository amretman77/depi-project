import json
from typing import Any

import pandas as pd
from kafka import KafkaProducer
from sqlalchemy import text

from depi_project.dbconnection.connection import get_engine
from depi_project.streaming.common import (
    BATCH_SIZE,
    BOOTSTRAP,
    SRC,
    STATE,
    TOPIC,
    ensure_objects,
)


def get_cursor(engine):
    with engine.connect() as conn:
        return conn.execute(
            text(f"SELECT last_created_at, last_id FROM {STATE} WHERE name = 'producer'")
        ).first()


def save_cursor(engine, ts, last_id):
    with engine.begin() as conn:
        conn.execute(
            text(f"""
                INSERT INTO {STATE} (name, last_created_at, last_id)
                VALUES ('producer', :ts, :id)
                ON CONFLICT (name) DO UPDATE
                SET last_created_at = EXCLUDED.last_created_at,
                    last_id = EXCLUDED.last_id"""),
            {"ts": ts, "id": last_id},
        )


def create_kafka_producer(bootstrap_servers: str = BOOTSTRAP) -> KafkaProducer:
    """Create a configured KafkaProducer using project-standard JSON serialization."""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        retries=3,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def fetch_events_batch(
    engine,
    cursor: tuple[Any, str] | None = None,
    limit: int = BATCH_SIZE,
    src_table: str = SRC,
) -> pd.DataFrame:
    """Fetch a deterministic slice of historical events ordered by (created_at, id)."""
    if cursor is None or cursor[0] is None or cursor[1] is None:
        query = text(
            f"SELECT * FROM {src_table} WHERE created_at IS NOT NULL "
            f"ORDER BY created_at, id LIMIT :n"
        )
        params: dict[str, Any] = {"n": int(limit)}
    else:
        query = text(
            f"SELECT * FROM {src_table} WHERE created_at IS NOT NULL "
            f"AND (created_at, id) > (:ts, :id) ORDER BY created_at, id LIMIT :n"
        )
        params = {"ts": cursor[0], "id": str(cursor[1]), "n": int(limit)}

    with engine.connect() as conn:
        return pd.read_sql(query, conn, params=params)


def serialize_event_records(
    df: pd.DataFrame,
    *,
    simulated: bool = False,
    simulation_id: str | None = None,
    cycle_number: int = 1,
) -> list[dict[str, Any]]:
    """Serialize a DataFrame of events into JSON-ready dicts, tagging simulated records."""
    if df.empty:
        return []
    records = json.loads(df.to_json(orient="records", date_format="iso"))
    if simulated:
        for rec in records:
            event_id = str(rec["id"])
            rec["is_simulated"] = True
            rec["simulation_id"] = simulation_id
            rec["cycle_number"] = int(cycle_number)
            rec["message_id"] = (
                f"{simulation_id}:{int(cycle_number)}:{event_id}"
                if simulation_id
                else f"sim:{int(cycle_number)}:{event_id}"
            )
    return records


def publish_records(
    producer: KafkaProducer,
    topic: str,
    records: list[dict[str, Any]],
    *,
    collect_metadata: bool = False,
    timeout_sec: float = 10.0,
) -> list[dict[str, Any]]:
    """Publish serialized event dicts to Kafka and flush; optionally return broker metadata."""
    futures = [
        (rec, producer.send(topic, key=str(rec["id"]), value=rec))
        for rec in records
    ]
    producer.flush()
    if not collect_metadata:
        return []

    delivered: list[dict[str, Any]] = []
    for rec, fut in futures:
        meta = fut.get(timeout=timeout_sec)
        delivered.append(
            {
                "record": rec,
                "topic": getattr(meta, "topic", topic),
                "partition": getattr(meta, "partition", None),
                "offset": getattr(meta, "offset", None),
            }
        )
    return delivered


def main():
    engine = get_engine()
    ensure_objects(engine)
    cursor = get_cursor(engine)

    df = fetch_events_batch(engine, cursor=cursor, limit=BATCH_SIZE, src_table=SRC)

    if df.empty:
        print("producer: nothing new to send")
        return

    records = serialize_event_records(df, simulated=False)
    producer = create_kafka_producer(BOOTSTRAP)
    try:
        publish_records(producer, TOPIC, records, collect_metadata=False)
    finally:
        producer.close()

    # move the cursor only after Kafka confirmed the whole batch
    save_cursor(engine, df["created_at"].iloc[-1].to_pydatetime(), str(df["id"].iloc[-1]))
    print(
        f"producer: sent {len(records):,} events "
        f"({df['created_at'].iloc[0]} to {df['created_at'].iloc[-1]})"
    )


if __name__ == "__main__":
    main()

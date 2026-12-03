import json

import pandas as pd
from kafka import KafkaConsumer
from sqlalchemy import text

from depi_project.dbconnection.connection import get_engine
from depi_project.streaming.common import BOOTSTRAP, DST, PK, TOPIC, ensure_stream_table


def main():
    engine = get_engine()
    ensure_stream_table(engine)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        group_id="depi-events-stream",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=10_000,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    records = [msg.value for msg in consumer]

    if not records:
        print("consumer: no messages")
        consumer.close()
        return

    df = pd.DataFrame(records).drop_duplicates(subset=PK)
    with engine.begin() as conn:
        existing = {
            r[0]
            for r in conn.execute(
                text(f"SELECT {PK} FROM {DST} WHERE {PK} = ANY(:ids)"),
                {"ids": df[PK].tolist()},
            )
        }
        df = df[~df[PK].isin(existing)]
        if not df.empty:
            df.to_sql("events_stream", conn, schema="silver", if_exists="append",
                      index=False, chunksize=5_000, method="multi")

    consumer.commit()  # commit offsets only after the DB write succeeded
    consumer.close()
    print(f"consumer: received {len(records):,}, wrote {len(df):,} new rows to {DST}")


if __name__ == "__main__":
    main()

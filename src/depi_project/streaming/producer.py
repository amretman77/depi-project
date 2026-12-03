import json

import pandas as pd
from kafka import KafkaProducer
from sqlalchemy import text

from depi_project.dbconnection.connection import get_engine
from depi_project.streaming.common import (
    BATCH_SIZE, BOOTSTRAP, PK, SRC, TOPIC, ensure_stream_table, last_streamed_id,
)


def main():
    engine = get_engine()
    ensure_stream_table(engine)
    last_id = last_streamed_id(engine)

    if last_id is None:
        query = text(f"SELECT * FROM {SRC} ORDER BY {PK} LIMIT :n")
        params = {"n": BATCH_SIZE}
    else:
        query = text(f"SELECT * FROM {SRC} WHERE {PK} > :last ORDER BY {PK} LIMIT :n")
        params = {"last": last_id, "n": BATCH_SIZE}
    with engine.connect() as conn:
        df = pd.read_sql(query, conn, params=params)

    if df.empty:
        print("producer: nothing new to send")
        return

    records = json.loads(df.to_json(orient="records", date_format="iso"))
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    for rec in records:
        producer.send(TOPIC, rec)
    producer.flush()
    producer.close()
    print(f"producer: sent {len(records):,} events (id {records[0][PK]} to {records[-1][PK]})")


if __name__ == "__main__":
    main()

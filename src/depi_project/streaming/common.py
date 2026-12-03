import os

from sqlalchemy import text

TOPIC = os.getenv("KAFKA_TOPIC", "thelook.events")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
BATCH_SIZE = int(os.getenv("STREAM_BATCH_SIZE", 1000))
SRC = "silver.events"
DST = "silver.events_stream"
PK = "id"


def ensure_stream_table(engine):
    """Create silver.events_stream with the same columns as silver.events."""
    with engine.begin() as conn:
        conn.execute(text(f"CREATE TABLE IF NOT EXISTS {DST} (LIKE {SRC} INCLUDING DEFAULTS)"))


def last_streamed_id(engine):
    with engine.connect() as conn:
        return conn.execute(text(f"SELECT MAX({PK}) FROM {DST}")).scalar()

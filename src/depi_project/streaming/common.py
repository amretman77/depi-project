import os

from sqlalchemy import text

TOPIC = os.getenv("KAFKA_TOPIC", "thelook.events")
SIMULATOR_TOPIC = os.getenv("SIMULATOR_KAFKA_TOPIC", "thelook.events.simulated")
SIMULATOR_CONSUMER_GROUP = os.getenv(
    "SIMULATOR_KAFKA_GROUP", "depi-events-simulator"
)
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
BATCH_SIZE = int(os.getenv("STREAM_BATCH_SIZE", 100000))

SRC = "silver.events"
AGG = "gold.fact_stream_events_hourly"
SIM_AGG = "stream.kafka_simulator_hourly"
STATE = "stream.state"
SIM_RUNS = "stream.kafka_simulator_runs"
SIM_MESSAGES = "stream.kafka_simulator_messages"
SIM_HEARTBEATS = "stream.kafka_simulator_heartbeats"


def ensure_objects(engine):
    """Create the stream schema and core streaming state table if missing."""
    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS stream"))

        conn.execute(
            text("""
            CREATE TABLE IF NOT EXISTS stream.state (
                name            text PRIMARY KEY,
                last_created_at timestamptz,
                last_id         text,
                last_offset     bigint
            )
        """)
        )


def ensure_simulator_objects(engine):
    """Idempotently create simulator state, message tracking, heartbeat, and hourly tables.

    All simulator tables live in the ``stream`` schema so existing ``gold`` Galaxy
    Schema tables, dbt views, and Airflow ``stream.state`` cursors remain untouched.
    """
    ensure_objects(engine)
    with engine.begin() as conn:
        conn.execute(
            text("""
            CREATE TABLE IF NOT EXISTS stream.kafka_simulator_runs (
                simulation_id     TEXT PRIMARY KEY,
                mode              TEXT NOT NULL CHECK (mode IN ('continuous', 'manual')),
                status            TEXT NOT NULL CHECK (
                    status IN ('starting', 'running', 'paused', 'stopping', 'stopped', 'completed', 'error')
                ),
                command           TEXT CHECK (command IN ('pause', 'resume', 'stop') OR command IS NULL),
                last_created_at   TIMESTAMPTZ,
                last_event_id     TEXT,
                cycle_number      INT NOT NULL DEFAULT 1,
                sent_count        BIGINT NOT NULL DEFAULT 0,
                consumed_count    BIGINT NOT NULL DEFAULT 0,
                processed_count   BIGINT NOT NULL DEFAULT 0,
                failed_count      BIGINT NOT NULL DEFAULT 0,
                replay_limit      BIGINT,
                sending_rate      DOUBLE PRECISION NOT NULL DEFAULT 10.0,
                wrap_around       BOOLEAN NOT NULL DEFAULT TRUE,
                error_message     TEXT,
                started_at        TIMESTAMPTZ,
                paused_at         TIMESTAMPTZ,
                stopped_at        TIMESTAMPTZ,
                updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        )
        conn.execute(
            text("""
            CREATE UNIQUE INDEX IF NOT EXISTS uq_active_kafka_simulator_run
            ON stream.kafka_simulator_runs ((1))
            WHERE status IN ('starting', 'running', 'paused', 'stopping')
        """)
        )
        conn.execute(
            text("""
            CREATE TABLE IF NOT EXISTS stream.kafka_simulator_heartbeats (
                service_name    TEXT PRIMARY KEY,
                status          TEXT NOT NULL,
                pid             INT,
                hostname        TEXT,
                last_heartbeat  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                details         TEXT
            )
        """)
        )
        conn.execute(
            text("""
            CREATE TABLE IF NOT EXISTS stream.kafka_simulator_messages (
                message_id        TEXT PRIMARY KEY,
                simulation_id     TEXT NOT NULL REFERENCES stream.kafka_simulator_runs(simulation_id),
                event_id          TEXT NOT NULL,
                event_created_at  TIMESTAMPTZ,
                event_type        TEXT,
                browser           TEXT,
                traffic_source    TEXT,
                kafka_topic       TEXT NOT NULL,
                kafka_partition   INT,
                kafka_offset      BIGINT,
                status            TEXT NOT NULL CHECK (status IN ('sent', 'consumed', 'processed', 'failed')),
                sent_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                consumed_at       TIMESTAMPTZ,
                processed_at      TIMESTAMPTZ,
                error_message     TEXT
            )
        """)
        )
        conn.execute(
            text("""
            CREATE INDEX IF NOT EXISTS idx_sim_messages_sim_status
            ON stream.kafka_simulator_messages (simulation_id, status)
        """)
        )
        conn.execute(
            text("""
            CREATE INDEX IF NOT EXISTS idx_sim_messages_processed_at
            ON stream.kafka_simulator_messages (processed_at DESC NULLS LAST)
        """)
        )
        conn.execute(
            text("""
            CREATE TABLE IF NOT EXISTS stream.kafka_simulator_hourly (
                date_key          INT      NOT NULL REFERENCES gold.dim_date(date_key),
                hour              SMALLINT NOT NULL,
                event_profile_key INT      NOT NULL REFERENCES gold.dim_event_profile(event_profile_key),
                event_count       BIGINT   NOT NULL DEFAULT 0,
                last_updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (date_key, hour, event_profile_key)
            )
        """)
        )

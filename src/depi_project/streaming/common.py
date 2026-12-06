import logging
import os
import random
import time

from sqlalchemy import text
from sqlalchemy.exc import OperationalError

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

# Advisory lock used to serialize simulator schema initialization across
# concurrent processes (controller, consumer, CLI initializer). Distinct from
# the controller's singleton advisory lock (94827101).
SIMULATOR_MIGRATION_LOCK_ID = 94827102
MIGRATION_MAX_RETRIES = 3
MIGRATION_RETRY_DELAY_SECONDS = 0.5
DEADLOCK_MAX_RETRIES = 3
DEADLOCK_RETRY_BASE_SECONDS = 0.08

_SIMULATOR_TABLES = frozenset({
    "state",
    "kafka_simulator_runs",
    "kafka_simulator_heartbeats",
    "kafka_simulator_messages",
    "kafka_simulator_hourly",
})
_SIMULATOR_MESSAGE_COLUMNS = frozenset({"event_timestamp", "published_at"})
_SIMULATOR_INDEXES = frozenset({
    "uq_active_kafka_simulator_run",
    "idx_sim_messages_sim_status",
    "idx_sim_messages_processed_at",
})

logger = logging.getLogger(__name__)


def is_deadlock_error(exc: BaseException) -> bool:
    """Return True if an exception represents a PostgreSQL deadlock or lock timeout."""
    orig = getattr(exc, "orig", exc)
    pgcode = getattr(orig, "pgcode", None)
    if pgcode in ("40P01", "55P03"):
        return True
    msg = str(exc).lower()
    return "deadlock detected" in msg or "deadlockdetected" in msg


def run_with_deadlock_retry(
    engine,
    fn,
    *,
    max_retries: int = DEADLOCK_MAX_RETRIES,
    base_delay: float = DEADLOCK_RETRY_BASE_SECONDS,
):
    """Execute a short write transaction with bounded deadlock retries.

    Each attempt runs inside ``with engine.begin() as conn:`` so any failed
    transaction is rolled back cleanly before retrying. Non-deadlock errors
    and exhausted retries are always re-raised without hiding failures.
    """
    attempts = max(1, int(max_retries))
    for attempt in range(1, attempts + 1):
        try:
            with engine.begin() as conn:
                return fn(conn)
        except OperationalError as exc:
            if not is_deadlock_error(exc) or attempt >= attempts:
                raise
            delay = base_delay * attempt + random.uniform(0.0, 0.05)
            logger.warning(
                "PostgreSQL deadlock/lock failure on attempt %d/%d; rolled back and retrying in %.3fs: %s",
                attempt,
                attempts,
                delay,
                exc,
            )
            time.sleep(delay)


def _run_migration(engine, apply_fn):
    """Run a schema-migration callback exactly once at a time.

    A PostgreSQL advisory lock serializes concurrent initializers so two
    processes never run simulator DDL simultaneously. The lock is session-level
    and committed immediately so the session is never left idle in transaction.
    Deadlock/lock-timeout failures are retried a bounded number of times after
    transaction rollback (secondary protection, not the primary guard).
    """
    is_pg = getattr(getattr(engine, "dialect", None), "name", None) == "postgresql"
    conn = engine.connect()
    try:
        if is_pg:
            with conn.begin():
                conn.execute(
                    text("SELECT pg_advisory_lock(:lock_id)"),
                    {"lock_id": SIMULATOR_MIGRATION_LOCK_ID},
                )

        for attempt in range(1, MIGRATION_MAX_RETRIES + 1):
            try:
                with conn.begin():
                    if is_pg:
                        conn.execute(text("SET LOCAL lock_timeout = '5s'"))
                    apply_fn(conn)
                return
            except OperationalError as exc:
                if attempt < MIGRATION_MAX_RETRIES:
                    logger.warning(
                        "Simulator schema migration attempt %d/%d failed (%s); "
                        "rolled back and retrying in %ss...",
                        attempt,
                        MIGRATION_MAX_RETRIES,
                        exc,
                        MIGRATION_RETRY_DELAY_SECONDS,
                    )
                    time.sleep(MIGRATION_RETRY_DELAY_SECONDS)
                else:
                    logger.error(
                        "Simulator schema migration failed after %d attempts.",
                        MIGRATION_MAX_RETRIES,
                    )
                    raise
    finally:
        if is_pg:
            try:
                with conn.begin():
                    conn.execute(
                        text("SELECT pg_advisory_unlock(:lock_id)"),
                        {"lock_id": SIMULATOR_MIGRATION_LOCK_ID},
                    )
            except Exception:
                pass
        conn.close()


def _is_simulator_schema_ready(conn) -> bool:
    """Return True when all simulator tables, required columns, and indexes already exist."""
    if getattr(getattr(conn, "dialect", None), "name", None) != "postgresql":
        return False

    existing_tables = {
        row[0]
        for row in conn.execute(
            text("""
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = 'stream'
                  AND table_name IN (
                      'state',
                      'kafka_simulator_runs',
                      'kafka_simulator_heartbeats',
                      'kafka_simulator_messages',
                      'kafka_simulator_hourly'
                  )
            """)
        ).fetchall()
    }
    if existing_tables != _SIMULATOR_TABLES:
        return False

    existing_cols = {
        row[0]
        for row in conn.execute(
            text("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'stream'
                  AND table_name = 'kafka_simulator_messages'
                  AND column_name IN ('event_timestamp', 'published_at')
            """)
        ).fetchall()
    }
    if existing_cols != _SIMULATOR_MESSAGE_COLUMNS:
        return False

    existing_indexes = {
        row[0]
        for row in conn.execute(
            text("""
                SELECT indexname
                FROM pg_indexes
                WHERE schemaname = 'stream'
                  AND indexname IN (
                      'uq_active_kafka_simulator_run',
                      'idx_sim_messages_sim_status',
                      'idx_sim_messages_processed_at'
                  )
            """)
        ).fetchall()
    }
    return existing_indexes == _SIMULATOR_INDEXES


def _apply_state_table(conn):
    """Create the stream schema and shared streaming-state table if missing."""
    conn.execute(text("CREATE SCHEMA IF NOT EXISTS stream"))

    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS stream.state (
            name            text PRIMARY KEY,
            last_created_at timestamptz,
            last_id         text,
            last_offset     bigint
        )
    """))


def ensure_objects(engine):
    """Create the schemas and streaming state table if missing.

    Used by the original Airflow producer/consumer pipeline and left as a
    simple idempotent creation so that pipeline is not modified.
    """
    with engine.begin() as conn:
        _apply_state_table(conn)


def _apply_simulator_schema(conn):
    """Apply simulator DDL only for missing tables, columns, or indexes."""
    if _is_simulator_schema_ready(conn):
        return

    is_pg = getattr(getattr(conn, "dialect", None), "name", None) == "postgresql"
    _apply_state_table(conn)

    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS stream.kafka_simulator_runs (
            simulation_id     TEXT PRIMARY KEY,
            mode              TEXT NOT NULL DEFAULT 'continuous',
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
            sending_rate      DOUBLE PRECISION NOT NULL DEFAULT 0.0,
            wrap_around       BOOLEAN NOT NULL DEFAULT FALSE,
            error_message     TEXT,
            started_at        TIMESTAMPTZ,
            paused_at         TIMESTAMPTZ,
            stopped_at        TIMESTAMPTZ,
            updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
    """))
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS stream.kafka_simulator_heartbeats (
            service_name    TEXT PRIMARY KEY,
            status          TEXT NOT NULL,
            pid             INT,
            hostname        TEXT,
            last_heartbeat  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            details         TEXT
        )
    """))
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS stream.kafka_simulator_messages (
            message_id        TEXT PRIMARY KEY,
            simulation_id     TEXT NOT NULL REFERENCES stream.kafka_simulator_runs(simulation_id),
            event_id          TEXT NOT NULL,
            event_timestamp   TIMESTAMPTZ,
            event_created_at  TIMESTAMPTZ,
            event_type        TEXT,
            browser           TEXT,
            traffic_source    TEXT,
            kafka_topic       TEXT NOT NULL,
            kafka_partition   INT,
            kafka_offset      BIGINT,
            status            TEXT NOT NULL CHECK (status IN ('sent', 'consumed', 'processed', 'failed')),
            published_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            sent_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            consumed_at       TIMESTAMPTZ,
            processed_at      TIMESTAMPTZ,
            error_message     TEXT
        )
    """))
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS stream.kafka_simulator_hourly (
            date_key          INT      NOT NULL REFERENCES gold.dim_date(date_key),
            hour              SMALLINT NOT NULL,
            event_profile_key INT      NOT NULL REFERENCES gold.dim_event_profile(event_profile_key),
            event_count       BIGINT   NOT NULL DEFAULT 0,
            last_updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (date_key, hour, event_profile_key)
        )
    """))

    existing_cols = set()
    existing_indexes = set()
    if is_pg:
        existing_cols = {
            row[0]
            for row in conn.execute(
                text("""
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = 'stream'
                      AND table_name = 'kafka_simulator_messages'
                """)
            ).fetchall()
        }
        existing_indexes = {
            row[0]
            for row in conn.execute(
                text("""
                    SELECT indexname
                    FROM pg_indexes
                    WHERE schemaname = 'stream'
                """)
            ).fetchall()
        }

    if "event_timestamp" not in existing_cols:
        conn.execute(text("""
            ALTER TABLE stream.kafka_simulator_messages
            ADD COLUMN IF NOT EXISTS event_timestamp TIMESTAMPTZ
        """))
    if "published_at" not in existing_cols:
        conn.execute(text("""
            ALTER TABLE stream.kafka_simulator_messages
            ADD COLUMN IF NOT EXISTS published_at TIMESTAMPTZ DEFAULT NOW()
        """))

    if "uq_active_kafka_simulator_run" not in existing_indexes:
        conn.execute(text("""
            CREATE UNIQUE INDEX IF NOT EXISTS uq_active_kafka_simulator_run
            ON stream.kafka_simulator_runs ((1))
            WHERE status IN ('starting', 'running', 'paused', 'stopping')
        """))
    if "idx_sim_messages_sim_status" not in existing_indexes:
        conn.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_sim_messages_sim_status
            ON stream.kafka_simulator_messages (simulation_id, status)
        """))
    if "idx_sim_messages_processed_at" not in existing_indexes:
        conn.execute(text("""
            CREATE INDEX IF NOT EXISTS idx_sim_messages_processed_at
            ON stream.kafka_simulator_messages (processed_at DESC NULLS LAST)
        """))


def ensure_simulator_objects(engine):
    """Idempotently initialize isolated simulator tables in the stream schema.

    Controlled initialization: performs a read-only catalog check first and
    skips all DDL when the schema is already up to date. When initialization or
    migration is needed, it is serialized with a PostgreSQL advisory migration
    lock and bounded deadlock retries after rollback.

    Keeps gold Galaxy Schema tables and Airflow stream.state cursors untouched.
    """
    with engine.connect() as conn:
        if _is_simulator_schema_ready(conn):
            return
    _run_migration(engine, _apply_simulator_schema)


def main() -> None:
    """Controlled CLI entry point to initialize simulator PostgreSQL objects."""
    from depi_project.dbconnection.connection import get_engine

    ensure_simulator_objects(get_engine())
    print("Simulator PostgreSQL schema initialized.")


if __name__ == "__main__":
    main()

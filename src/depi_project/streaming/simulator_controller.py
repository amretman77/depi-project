"""Dedicated Kafka Event Simulator Controller independent of Streamlit and Airflow.

Replays historical records from ``silver.events`` through the shared Kafka Producer
helpers into the real Apache Kafka broker on ``SIMULATOR_KAFKA_TOPIC`` while
persisting checkpoints, lifecycle tracking, and heartbeats in PostgreSQL.
"""

from __future__ import annotations

import logging
import os
import signal
import sys
import threading
import time
from typing import Any, Callable

from sqlalchemy import text

from depi_project.dbconnection.connection import get_engine
from depi_project.streaming.common import (
    BOOTSTRAP,
    SIMULATOR_TOPIC,
    SIM_MESSAGES,
    SIM_RUNS,
    SRC,
    ensure_simulator_objects,
)
from depi_project.streaming.producer import (
    create_kafka_producer,
    fetch_events_batch,
    publish_records,
    serialize_event_records,
)
from depi_project.streaming.simulator_state import (
    get_active_simulation,
    get_simulation_by_id,
    record_heartbeat,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("simulator_controller")

CONTROLLER_ADVISORY_LOCK_ID = 94827101


class SimulatorController:
    """Stateful, single-instance controller for Continuous and Manual Kafka Replay."""

    def __init__(
        self,
        engine=None,
        topic: str = SIMULATOR_TOPIC,
        bootstrap_servers: str = BOOTSTRAP,
        src_table: str = SRC,
        batch_cap: int = 50,
        poll_interval: float = 0.25,
        producer_factory: Callable[[str], Any] = create_kafka_producer,
    ) -> None:
        self.engine = engine if engine is not None else get_engine()
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers
        self.src_table = src_table
        self.batch_cap = max(1, int(batch_cap))
        self.poll_interval = max(0.05, float(poll_interval))
        self.producer_factory = producer_factory
        self.stop_event = threading.Event()
        self._producer: Any = None
        self._lock_conn: Any = None

    def _get_producer(self):
        if self._producer is None:
            self._producer = self.producer_factory(self.bootstrap_servers)
        return self._producer

    def _close_producer(self) -> None:
        if self._producer is not None:
            try:
                self._producer.flush()
            except Exception:
                pass
            try:
                self._producer.close()
            except Exception:
                pass
            self._producer = None

    def acquire_singleton_lock(self) -> bool:
        """Acquire a PostgreSQL advisory lock so two controllers never run concurrently."""
        if self.engine.dialect.name != "postgresql":
            return True
        if self._lock_conn is None:
            self._lock_conn = self.engine.connect()
        acquired = self._lock_conn.execute(
            text("SELECT pg_try_advisory_lock(:lock_id)"),
            {"lock_id": CONTROLLER_ADVISORY_LOCK_ID},
        ).scalar()
        return bool(acquired)

    def release_singleton_lock(self) -> None:
        if self._lock_conn is not None:
            try:
                if self.engine.dialect.name == "postgresql":
                    self._lock_conn.execute(
                        text("SELECT pg_advisory_unlock(:lock_id)"),
                        {"lock_id": CONTROLLER_ADVISORY_LOCK_ID},
                    )
            except Exception:
                pass
            try:
                self._lock_conn.close()
            except Exception:
                pass
            self._lock_conn = None

    def recover_on_startup(self) -> None:
        """Safely handle Docker container restarts for any in-flight simulation run."""
        ensure_simulator_objects(self.engine)
        active = get_active_simulation(self.engine)
        if active is None:
            record_heartbeat(self.engine, "simulator_controller", status="idle", details="ready")
            return

        sim_id = active["simulation_id"]
        status = active["status"]
        if status == "stopping":
            with self.engine.begin() as conn:
                conn.execute(
                    text(f"""
                        UPDATE {SIM_RUNS}
                        SET status = 'stopped', command = NULL,
                            stopped_at = COALESCE(stopped_at, NOW()), updated_at = NOW()
                        WHERE simulation_id = :sid
                    """),
                    {"sid": sim_id},
                )
            logger.info("Startup recovery finalized stopping run %s -> stopped", sim_id)
        elif status in ("starting", "running"):
            logger.info(
                "Startup recovery resuming run %s from checkpoint (%s, %s)",
                sim_id,
                active.get("last_created_at"),
                active.get("last_event_id"),
            )
        record_heartbeat(self.engine, "simulator_controller", status="online", details=f"recovered:{sim_id}")

    def _update_run(self, sim_id: str, assignments: str, params: dict[str, Any] | None = None) -> None:
        p = dict(params or {})
        p["sid"] = sim_id
        with self.engine.begin() as conn:
            conn.execute(
                text(f"""
                    UPDATE {SIM_RUNS}
                    SET {assignments}, updated_at = NOW()
                    WHERE simulation_id = :sid
                """),
                p,
            )

    def _sleep_interruptibly(self, seconds: float, sim_id: str) -> None:
        """Sleep up to `seconds` while checking stop_event and DB pause/stop commands."""
        deadline = time.monotonic() + seconds
        while not self.stop_event.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(min(self.poll_interval, remaining))
            run = get_simulation_by_id(self.engine, sim_id)
            if not run or run.get("command") in ("pause", "stop") or run.get("status") == "stopping":
                return

    def run_once(self) -> dict[str, Any]:
        """Execute a single deterministic controller tick and return action metadata."""
        record_heartbeat(self.engine, "simulator_controller", status="online", details="polling")

        run = get_active_simulation(self.engine)
        if run is None:
            return {"action": "idle", "sent": 0}

        sim_id = run["simulation_id"]
        status = run["status"]
        cmd = run.get("command")

        # Handle stop command first
        if cmd == "stop" or status == "stopping":
            self._close_producer()
            self._update_run(
                sim_id,
                "status = 'stopped', command = NULL, stopped_at = COALESCE(stopped_at, NOW())",
            )
            record_heartbeat(self.engine, "simulator_controller", status="idle", details=f"stopped:{sim_id}")
            return {"action": "stopped", "simulation_id": sim_id, "sent": 0}

        # Handle pause command
        if cmd == "pause":
            self._close_producer()
            self._update_run(
                sim_id,
                "status = 'paused', command = NULL, paused_at = NOW()",
            )
            record_heartbeat(self.engine, "simulator_controller", status="paused", details=f"paused:{sim_id}")
            return {"action": "paused", "simulation_id": sim_id, "sent": 0}

        # Handle paused state
        if status == "paused":
            if cmd == "resume":
                self._update_run(sim_id, "status = 'running', command = NULL")
                run["status"] = "running"
                run["command"] = None
            else:
                record_heartbeat(self.engine, "simulator_controller", status="paused", details=f"paused:{sim_id}")
                return {"action": "paused_wait", "simulation_id": sim_id, "sent": 0}

        if status == "starting":
            self._update_run(sim_id, "status = 'running', started_at = COALESCE(started_at, NOW())")

        mode = run["mode"]
        rate = max(0.1, float(run.get("sending_rate") or 10.0))
        sent_so_far = int(run.get("sent_count") or 0)
        replay_limit = int(run["replay_limit"]) if run.get("replay_limit") is not None else None
        cycle_number = int(run.get("cycle_number") or 1)
        wrap_around = bool(run.get("wrap_around", True))

        if mode == "manual" and replay_limit is not None and sent_so_far >= replay_limit:
            self._close_producer()
            self._update_run(sim_id, "status = 'completed', command = NULL, stopped_at = NOW()")
            return {"action": "completed", "simulation_id": sim_id, "sent": 0}

        # Compute micro-batch size (~0.5s worth of events, capped at batch_cap)
        batch_size = min(max(1, int(round(rate * 0.5))), self.batch_cap)
        if mode == "manual" and replay_limit is not None:
            batch_size = min(batch_size, replay_limit - sent_so_far)

        cursor = None
        if run.get("last_created_at") is not None and run.get("last_event_id") is not None:
            cursor = (run["last_created_at"], str(run["last_event_id"]))

        t0 = time.monotonic()
        df = fetch_events_batch(
            self.engine,
            cursor=cursor,
            limit=batch_size,
            src_table=self.src_table,
        )

        # Handle end of dataset
        if df.empty:
            if mode == "continuous" and wrap_around and cursor is not None:
                cycle_number += 1
                df = fetch_events_batch(
                    self.engine,
                    cursor=None,
                    limit=batch_size,
                    src_table=self.src_table,
                )
                if df.empty:
                    self._update_run(
                        sim_id,
                        "status = 'error', error_message = :err, stopped_at = NOW()",
                        {"err": f"Source table {self.src_table} contains no events."},
                    )
                    return {"action": "error", "simulation_id": sim_id, "sent": 0}
            elif cursor is None:
                self._update_run(
                    sim_id,
                    "status = 'error', error_message = :err, stopped_at = NOW()",
                    {"err": f"Source table {self.src_table} contains no events."},
                )
                return {"action": "error", "simulation_id": sim_id, "sent": 0}
            else:
                self._close_producer()
                self._update_run(sim_id, "status = 'completed', command = NULL, stopped_at = NOW()")
                return {"action": "completed", "simulation_id": sim_id, "sent": 0}

        records = serialize_event_records(
            df,
            simulated=True,
            simulation_id=sim_id,
            cycle_number=cycle_number,
        )

        producer = self._get_producer()
        delivered = publish_records(producer, self.topic, records, collect_metadata=True)

        msg_rows = [
            {
                "message_id": item["record"]["message_id"],
                "simulation_id": sim_id,
                "event_id": str(item["record"]["id"]),
                "event_created_at": item["record"].get("created_at"),
                "event_type": item["record"].get("event_type"),
                "browser": item["record"].get("browser"),
                "traffic_source": item["record"].get("traffic_source"),
                "kafka_topic": item["topic"],
                "kafka_partition": item["partition"],
                "kafka_offset": item["offset"],
            }
            for item in delivered
        ]

        last_ts = df["created_at"].iloc[-1].to_pydatetime() if hasattr(df["created_at"].iloc[-1], "to_pydatetime") else df["created_at"].iloc[-1]
        last_event_id = str(df["id"].iloc[-1])

        with self.engine.begin() as conn:
            inserted_count = 0
            for m_row in msg_rows:
                res = conn.execute(
                    text(f"""
                        INSERT INTO {SIM_MESSAGES} (
                            message_id, simulation_id, event_id, event_created_at,
                            event_type, browser, traffic_source,
                            kafka_topic, kafka_partition, kafka_offset,
                            status, sent_at
                        ) VALUES (
                            :message_id, :simulation_id, :event_id, :event_created_at,
                            :event_type, :browser, :traffic_source,
                            :kafka_topic, :kafka_partition, :kafka_offset,
                            'sent', NOW()
                        )
                        ON CONFLICT (message_id) DO NOTHING
                    """),
                    m_row,
                )
                inserted_count += int(res.rowcount or 0)

            new_sent_count = sent_so_far + inserted_count
            completed_now = mode == "manual" and replay_limit is not None and new_sent_count >= replay_limit
            next_status = "completed" if completed_now else "running"
            stopped_expr = "NOW()" if completed_now else "stopped_at"

            conn.execute(
                text(f"""
                    UPDATE {SIM_RUNS}
                    SET status = :status,
                        last_created_at = :last_ts,
                        last_event_id = :last_id,
                        cycle_number = :cycle_num,
                        sent_count = :sent_count,
                        stopped_at = {stopped_expr},
                        updated_at = NOW()
                    WHERE simulation_id = :sid
                """),
                {
                    "status": next_status,
                    "last_ts": last_ts,
                    "last_id": last_event_id,
                    "cycle_num": cycle_number,
                    "sent_count": new_sent_count,
                    "sid": sim_id,
                },
            )

        record_heartbeat(
            self.engine,
            "simulator_controller",
            status="running",
            details=f"{sim_id}:sent={new_sent_count}",
        )

        # Pace publishing to match configured events/sec
        elapsed = time.monotonic() - t0
        target_duration = len(records) / rate
        wait_sec = target_duration - elapsed
        if wait_sec > 0 and not completed_now:
            self._sleep_interruptibly(wait_sec, sim_id)

        return {
            "action": "completed" if completed_now else "sent",
            "simulation_id": sim_id,
            "sent": len(records),
            "sent_count": new_sent_count,
            "cycle_number": cycle_number,
        }

    def shutdown_gracefully(self) -> None:
        """Flush producer, preserve checkpoint, and mark running state paused on shutdown."""
        logger.info("SimulatorController shutting down gracefully...")
        self.stop_event.set()
        self._close_producer()
        try:
            active = get_active_simulation(self.engine)
            if active and active["status"] in ("starting", "running"):
                self._update_run(
                    active["simulation_id"],
                    "status = 'paused', command = NULL, paused_at = NOW()",
                )
            elif active and active["status"] == "stopping":
                self._update_run(
                    active["simulation_id"],
                    "status = 'stopped', command = NULL, stopped_at = NOW()",
                )
            record_heartbeat(self.engine, "simulator_controller", status="stopped", details="shutdown")
        except Exception as exc:
            logger.warning("Failed to record shutdown state: %s", exc)
        finally:
            self.release_singleton_lock()

    def run_forever(self) -> None:
        """Run the controller poll/publish loop until SIGTERM/SIGINT."""
        if not self.acquire_singleton_lock():
            logger.error("Another SimulatorController holds the singleton advisory lock; exiting.")
            sys.exit(1)

        self.recover_on_startup()
        logger.info(
            "SimulatorController started (topic=%s, bootstrap=%s)",
            self.topic,
            self.bootstrap_servers,
        )

        while not self.stop_event.is_set():
            try:
                res = self.run_once()
                if res["action"] in ("idle", "paused_wait", "stopped", "completed", "error"):
                    self.stop_event.wait(self.poll_interval)
            except Exception as exc:
                logger.exception("SimulatorController loop error: %s", exc)
                try:
                    active = get_active_simulation(self.engine)
                    if active:
                        self._update_run(
                            active["simulation_id"],
                            "status = 'error', error_message = :err, stopped_at = NOW()",
                            {"err": str(exc)[:500]},
                        )
                    record_heartbeat(
                        self.engine,
                        "simulator_controller",
                        status="error",
                        details=str(exc)[:200],
                    )
                except Exception:
                    pass
                self._close_producer()
                self.stop_event.wait(1.0)

        self.shutdown_gracefully()


def main() -> None:
    controller = SimulatorController()

    def _handle_signal(signum, _frame):
        logger.info("Received signal %s", signum)
        controller.stop_event.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    controller.run_forever()


if __name__ == "__main__":
    main()

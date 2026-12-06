"""Persistent state, command queue, heartbeat, and telemetry helpers for the Kafka Simulator."""

from __future__ import annotations

from datetime import datetime, timezone
import os
import socket
from typing import Any
import uuid

import pandas as pd
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from depi_project.streaming.common import (
    SIM_AGG,
    SIM_HEARTBEATS,
    SIM_MESSAGES,
    SIM_RUNS,
    ensure_simulator_objects,
)

ACTIVE_STATUSES = ("starting", "running", "paused", "stopping")
HEARTBEAT_TTL_SECONDS = 15.0


class SimulationConflictError(RuntimeError):
    """Raised when attempting to start a simulation while another is active."""


class SimulationValidationError(ValueError):
    """Raised when simulation control parameters are invalid."""


def _row_to_dict(row) -> dict[str, Any] | None:
    if row is None:
        return None
    return dict(row._mapping)


def get_active_simulation(engine) -> dict[str, Any] | None:
    """Return the currently active simulation run, if any."""
    with engine.connect() as conn:
        row = conn.execute(
            text(f"""
                SELECT *
                FROM {SIM_RUNS}
                WHERE status IN ('starting', 'running', 'paused', 'stopping')
                ORDER BY updated_at DESC
                LIMIT 1
            """)
        ).first()
    return _row_to_dict(row)


def get_latest_simulation(engine) -> dict[str, Any] | None:
    """Return the most recent simulation run (active or finished)."""
    with engine.connect() as conn:
        row = conn.execute(
            text(f"""
                SELECT *
                FROM {SIM_RUNS}
                ORDER BY COALESCE(started_at, updated_at) DESC, updated_at DESC
                LIMIT 1
            """)
        ).first()
    return _row_to_dict(row)


def get_simulation_by_id(engine, simulation_id: str) -> dict[str, Any] | None:
    """Fetch a single simulation run by simulation_id."""
    with engine.connect() as conn:
        row = conn.execute(
            text(f"SELECT * FROM {SIM_RUNS} WHERE simulation_id = :sid"),
            {"sid": simulation_id},
        ).first()
    return _row_to_dict(row)


def get_last_simulator_checkpoint(engine) -> tuple[Any, str] | None:
    """Return the last published (created_at, event_id) checkpoint across simulator runs."""
    with engine.connect() as conn:
        row = conn.execute(
            text(f"""
                SELECT last_created_at, last_event_id
                FROM {SIM_RUNS}
                WHERE last_created_at IS NOT NULL AND last_event_id IS NOT NULL
                ORDER BY updated_at DESC
                LIMIT 1
            """)
        ).first()
    if row is None:
        return None
    return (row[0], str(row[1]))


def is_service_alive(heartbeat_row: dict[str, Any] | None, ttl_seconds: float = HEARTBEAT_TTL_SECONDS) -> bool:
    """Return True if a service heartbeat was recorded within ttl_seconds."""
    if not heartbeat_row or not heartbeat_row.get("last_heartbeat"):
        return False
    hb = heartbeat_row["last_heartbeat"]
    if hb.tzinfo is None:
        hb = hb.replace(tzinfo=timezone.utc)
    age = (datetime.now(timezone.utc) - hb).total_seconds()
    return age <= ttl_seconds and heartbeat_row.get("status") != "stopped"


def record_heartbeat(
    engine,
    service_name: str,
    status: str = "online",
    details: str | None = None,
) -> None:
    """Upsert a service liveness heartbeat in PostgreSQL."""
    with engine.begin() as conn:
        conn.execute(
            text(f"""
                INSERT INTO {SIM_HEARTBEATS}
                    (service_name, status, pid, hostname, last_heartbeat, details)
                VALUES
                    (:svc, :status, :pid, :host, NOW(), :details)
                ON CONFLICT (service_name) DO UPDATE SET
                    status = EXCLUDED.status,
                    pid = EXCLUDED.pid,
                    hostname = EXCLUDED.hostname,
                    last_heartbeat = NOW(),
                    details = EXCLUDED.details
            """),
            {
                "svc": service_name,
                "status": status,
                "pid": os.getpid(),
                "host": socket.gethostname(),
                "details": details,
            },
        )


def get_service_heartbeats(engine) -> dict[str, dict[str, Any]]:
    """Return service heartbeats keyed by service_name with computed alive flag."""
    with engine.connect() as conn:
        rows = conn.execute(text(f"SELECT * FROM {SIM_HEARTBEATS}")).fetchall()
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        d = dict(r._mapping)
        d["alive"] = is_service_alive(d)
        out[d["service_name"]] = d
    return out


def request_start_simulation(
    engine,
    mode: str,
    sending_rate: float,
    replay_limit: int | None = None,
    wrap_around: bool = True,
    resume_from_last_checkpoint: bool = False,
) -> dict[str, Any]:
    """Create a new simulation run request in PostgreSQL while preventing concurrency."""
    ensure_simulator_objects(engine)

    if mode not in ("continuous", "manual"):
        raise SimulationValidationError(f"Unsupported simulation mode: {mode!r}")

    rate = float(sending_rate)
    if rate <= 0 or rate > 500:
        raise SimulationValidationError("Sending rate must be between 0.1 and 500 events/sec.")

    limit_val: int | None = None
    if mode == "manual":
        if replay_limit is None or int(replay_limit) < 1:
            raise SimulationValidationError("Manual replay mode requires replay_limit >= 1.")
        limit_val = int(replay_limit)

    active = get_active_simulation(engine)
    if active is not None:
        raise SimulationConflictError(
            f"Simulation '{active['simulation_id']}' is already {active['status']}. "
            "Pause, resume, or stop it before starting a new run."
        )

    last_ts = None
    last_id = None
    if resume_from_last_checkpoint:
        ckpt = get_last_simulator_checkpoint(engine)
        if ckpt is not None:
            last_ts, last_id = ckpt

    sim_id = f"sim-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"

    try:
        with engine.begin() as conn:
            conn.execute(
                text(f"""
                    INSERT INTO {SIM_RUNS} (
                        simulation_id, mode, status, command,
                        last_created_at, last_event_id,
                        cycle_number, sent_count, consumed_count, processed_count, failed_count,
                        replay_limit, sending_rate, wrap_around,
                        started_at, updated_at
                    ) VALUES (
                        :sid, :mode, 'starting', NULL,
                        :last_ts, :last_id,
                        1, 0, 0, 0, 0,
                        :replay_limit, :sending_rate, :wrap_around,
                        NOW(), NOW()
                    )
                """),
                {
                    "sid": sim_id,
                    "mode": mode,
                    "last_ts": last_ts,
                    "last_id": last_id,
                    "replay_limit": limit_val,
                    "sending_rate": rate,
                    "wrap_around": bool(wrap_around) if mode == "continuous" else False,
                },
            )
    except IntegrityError as exc:
        raise SimulationConflictError(
            "Another simulation run is already active."
        ) from exc

    return get_simulation_by_id(engine, sim_id) or {}


def request_pause_simulation(engine, simulation_id: str | None = None) -> dict[str, Any]:
    """Signal the active running simulation to pause cleanly."""
    active = get_active_simulation(engine) if simulation_id is None else get_simulation_by_id(engine, simulation_id)
    if not active or active["status"] not in ("starting", "running"):
        raise SimulationValidationError("No running simulation is available to pause.")

    with engine.begin() as conn:
        conn.execute(
            text(f"""
                UPDATE {SIM_RUNS}
                SET command = 'pause', updated_at = NOW()
                WHERE simulation_id = :sid AND status IN ('starting', 'running')
            """),
            {"sid": active["simulation_id"]},
        )
    return get_simulation_by_id(engine, active["simulation_id"]) or {}


def request_resume_simulation(engine, simulation_id: str | None = None) -> dict[str, Any]:
    """Signal a paused simulation to resume from its saved checkpoint."""
    active = get_active_simulation(engine) if simulation_id is None else get_simulation_by_id(engine, simulation_id)
    if not active or active["status"] != "paused":
        raise SimulationValidationError("No paused simulation is available to resume.")

    with engine.begin() as conn:
        conn.execute(
            text(f"""
                UPDATE {SIM_RUNS}
                SET command = 'resume', updated_at = NOW()
                WHERE simulation_id = :sid AND status = 'paused'
            """),
            {"sid": active["simulation_id"]},
        )
    return get_simulation_by_id(engine, active["simulation_id"]) or {}


def request_stop_simulation(engine, simulation_id: str | None = None) -> dict[str, Any]:
    """Signal an active simulation to stop; finalize immediately if controller is offline."""
    active = get_active_simulation(engine) if simulation_id is None else get_simulation_by_id(engine, simulation_id)
    if not active or active["status"] not in ACTIVE_STATUSES:
        raise SimulationValidationError("No active simulation is available to stop.")

    heartbeats = get_service_heartbeats(engine)
    controller_alive = heartbeats.get("simulator_controller", {}).get("alive", False)

    with engine.begin() as conn:
        if controller_alive and active["status"] in ("starting", "running"):
            conn.execute(
                text(f"""
                    UPDATE {SIM_RUNS}
                    SET command = 'stop', status = 'stopping', updated_at = NOW()
                    WHERE simulation_id = :sid AND status IN ('starting', 'running')
                """),
                {"sid": active["simulation_id"]},
            )
        else:
            conn.execute(
                text(f"""
                    UPDATE {SIM_RUNS}
                    SET status = 'stopped', command = NULL,
                        stopped_at = COALESCE(stopped_at, NOW()), updated_at = NOW()
                    WHERE simulation_id = :sid AND status IN ('starting', 'running', 'paused', 'stopping')
                """),
                {"sid": active["simulation_id"]},
            )
    return get_simulation_by_id(engine, active["simulation_id"]) or {}


def update_simulation_rate(engine, sending_rate: float, simulation_id: str | None = None) -> dict[str, Any]:
    """Update the sending rate (events/sec) for the active simulation."""
    rate = float(sending_rate)
    if rate <= 0 or rate > 500:
        raise SimulationValidationError("Sending rate must be between 0.1 and 500 events/sec.")
    active = get_active_simulation(engine) if simulation_id is None else get_simulation_by_id(engine, simulation_id)
    if not active or active["status"] not in ACTIVE_STATUSES:
        raise SimulationValidationError("No active simulation found to update.")
    with engine.begin() as conn:
        conn.execute(
            text(f"""
                UPDATE {SIM_RUNS}
                SET sending_rate = :rate, updated_at = NOW()
                WHERE simulation_id = :sid
            """),
            {"rate": rate, "sid": active["simulation_id"]},
        )
    return get_simulation_by_id(engine, active["simulation_id"]) or {}


def list_recent_simulations(engine, limit: int = 10) -> pd.DataFrame:
    """Return recent simulation runs for audit/history display."""
    with engine.connect() as conn:
        return pd.read_sql(
            text(f"""
                SELECT
                    simulation_id, mode, status, cycle_number,
                    sent_count, consumed_count, processed_count, failed_count,
                    replay_limit, sending_rate, last_event_id,
                    started_at, paused_at, stopped_at, updated_at
                FROM {SIM_RUNS}
                ORDER BY COALESCE(started_at, updated_at) DESC
                LIMIT :lim
            """),
            conn,
            params={"lim": int(limit)},
        )


def get_simulation_message_counts(engine, simulation_id: str | None = None) -> dict[str, int]:
    """Return exact message lifecycle counts from stream.kafka_simulator_messages."""
    where_sql = "WHERE simulation_id = :sid" if simulation_id else ""
    params = {"sid": simulation_id} if simulation_id else {}
    with engine.connect() as conn:
        row = conn.execute(
            text(f"""
                SELECT
                    COUNT(*)::bigint AS total_sent_records,
                    COUNT(*) FILTER (WHERE status IN ('consumed', 'processed', 'failed'))::bigint AS total_consumed_records,
                    COUNT(*) FILTER (WHERE status = 'processed')::bigint AS total_processed_records,
                    COUNT(*) FILTER (WHERE status = 'failed')::bigint AS total_failed_records,
                    COUNT(*) FILTER (WHERE status = 'sent')::bigint AS in_flight_records
                FROM {SIM_MESSAGES}
                {where_sql}
            """),
            params,
        ).first()
    if row is None:
        return {
            "total_sent_records": 0,
            "total_consumed_records": 0,
            "total_processed_records": 0,
            "total_failed_records": 0,
            "in_flight_records": 0,
        }
    return {k: int(v or 0) for k, v in row._mapping.items()}

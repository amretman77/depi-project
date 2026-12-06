"""Streamlit service layer for Kafka Event Simulator control and streaming telemetry."""

from __future__ import annotations

from pathlib import Path
import sys
from typing import Any

import pandas as pd
from sqlalchemy import text

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from depi_project.streaming.common import (  # noqa: E402
    SIMULATOR_CONSUMER_GROUP,
    SIMULATOR_TOPIC,
    SIM_AGG,
    SIM_MESSAGES,
    ensure_simulator_objects,
)
from depi_project.streaming.simulator_state import (  # noqa: E402
    SimulationConflictError,
    SimulationValidationError,
    get_active_simulation,
    get_last_simulator_checkpoint,
    get_latest_simulation,
    get_service_heartbeats,
    get_simulation_message_counts,
    list_recent_simulations,
    request_pause_simulation,
    request_resume_simulation,
    request_start_simulation,
    request_stop_simulation,
    update_simulation_rate,
)
from streamlit_app.services.database import DatabaseQueryError, get_db_engine  # noqa: E402


def ensure_simulator_schema() -> None:
    """Ensure simulator tracking tables exist in the stream schema."""
    try:
        ensure_simulator_objects(get_db_engine())
    except Exception as exc:
        raise DatabaseQueryError(f"Failed to initialize simulator tables: {exc}") from exc


def start_simulator_run(
    mode: str,
    sending_rate: float,
    replay_limit: int | None = None,
    wrap_around: bool = True,
    resume_from_last_checkpoint: bool = False,
) -> dict[str, Any]:
    """Start a new simulator run via PostgreSQL command state."""
    return request_start_simulation(
        get_db_engine(),
        mode=mode,
        sending_rate=sending_rate,
        replay_limit=replay_limit,
        wrap_around=wrap_around,
        resume_from_last_checkpoint=resume_from_last_checkpoint,
    )


def pause_simulator_run(simulation_id: str | None = None) -> dict[str, Any]:
    return request_pause_simulation(get_db_engine(), simulation_id=simulation_id)


def resume_simulator_run(simulation_id: str | None = None) -> dict[str, Any]:
    return request_resume_simulation(get_db_engine(), simulation_id=simulation_id)


def stop_simulator_run(simulation_id: str | None = None) -> dict[str, Any]:
    return request_stop_simulation(get_db_engine(), simulation_id=simulation_id)


def set_simulator_rate(sending_rate: float, simulation_id: str | None = None) -> dict[str, Any]:
    return update_simulation_rate(
        get_db_engine(), sending_rate=sending_rate, simulation_id=simulation_id
    )


def get_simulator_dashboard_snapshot() -> dict[str, Any]:
    """Fetch current simulator run, service heartbeats, KPIs, and visualizations."""
    engine = get_db_engine()
    ensure_simulator_objects(engine)

    active = get_active_simulation(engine)
    latest = active or get_latest_simulation(engine)
    heartbeats = get_service_heartbeats(engine)
    last_ckpt = get_last_simulator_checkpoint(engine)
    recent_runs = list_recent_simulations(engine, limit=10)

    # Aggregate message counts across ALL simulated runs + current run
    all_counts = get_simulation_message_counts(engine, simulation_id=None)
    run_counts = (
        get_simulation_message_counts(engine, simulation_id=latest["simulation_id"])
        if latest
        else all_counts
    )

    with engine.connect() as conn:
        epm_row = conn.execute(
            text(f"""
                SELECT
                    COUNT(*) FILTER (WHERE processed_at >= NOW() - INTERVAL '60 seconds')::bigint AS events_last_min,
                    COUNT(*) FILTER (WHERE processed_at >= NOW() - INTERVAL '5 minutes')::bigint AS events_last_5m
                FROM {SIM_MESSAGES}
                WHERE status = 'processed'
            """)
        ).first()
        events_last_min = int(epm_row[0] or 0) if epm_row else 0
        events_last_5m = int(epm_row[1] or 0) if epm_row else 0

        timeline_df = pd.read_sql(
            text(f"""
                SELECT
                    DATE_TRUNC('minute', processed_at) AS minute_bucket,
                    COUNT(*)::bigint AS processed_events
                FROM {SIM_MESSAGES}
                WHERE status = 'processed'
                  AND processed_at >= NOW() - INTERVAL '60 minutes'
                GROUP BY 1
                ORDER BY 1
            """),
            conn,
        )

        event_type_df = pd.read_sql(
            text(f"""
                SELECT
                    COALESCE(event_type, 'Unknown') AS event_type,
                    COUNT(*) FILTER (WHERE status = 'processed')::bigint AS processed_events,
                    COUNT(*)::bigint AS total_sent
                FROM {SIM_MESSAGES}
                GROUP BY 1
                ORDER BY total_sent DESC
            """),
            conn,
        )

        hourly_df = pd.read_sql(
            text(f"""
                SELECT
                    sh.hour::int AS hour,
                    ep.event_type,
                    SUM(sh.event_count)::bigint AS event_count
                FROM {SIM_AGG} sh
                JOIN gold.dim_event_profile ep ON ep.event_profile_key = sh.event_profile_key
                GROUP BY sh.hour, ep.event_type
                ORDER BY sh.hour, ep.event_type
            """),
            conn,
        )

        latest_events_df = pd.read_sql(
            text(f"""
                SELECT
                    message_id,
                    simulation_id,
                    event_id,
                    event_type,
                    browser,
                    traffic_source,
                    kafka_partition,
                    kafka_offset,
                    status,
                    sent_at,
                    consumed_at,
                    processed_at
                FROM {SIM_MESSAGES}
                ORDER BY COALESCE(processed_at, consumed_at, sent_at) DESC
                LIMIT 50
            """),
            conn,
        )

    consumed_total = all_counts["total_consumed_records"]
    processed_total = all_counts["total_processed_records"]
    success_rate: float | None = (
        (processed_total / consumed_total) * 100.0 if consumed_total > 0 else None
    )

    return {
        "topic": SIMULATOR_TOPIC,
        "consumer_group": SIMULATOR_CONSUMER_GROUP,
        "active_run": active,
        "latest_run": latest,
        "heartbeats": heartbeats,
        "last_checkpoint": last_ckpt,
        "recent_runs": recent_runs,
        "all_counts": all_counts,
        "run_counts": run_counts,
        "events_per_minute": events_last_min,
        "avg_epm_5m": round(events_last_5m / 5.0, 1),
        "success_rate_pct": success_rate,
        "timeline_df": timeline_df,
        "event_type_df": event_type_df,
        "hourly_df": hourly_df,
        "latest_events_df": latest_events_df,
    }


__all__ = [
    "SimulationConflictError",
    "SimulationValidationError",
    "ensure_simulator_schema",
    "get_simulator_dashboard_snapshot",
    "pause_simulator_run",
    "resume_simulator_run",
    "set_simulator_rate",
    "start_simulator_run",
    "stop_simulator_run",
]

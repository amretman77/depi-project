"""08 · Real-Time Activity — Simulated Kafka Event Streaming & Monitoring."""

from __future__ import annotations

import html
from pathlib import Path
import sys

import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from streamlit_app.components.charts import (  # noqa: E402
    PALETTE,
    render_chart_header,
    style_plotly_figure,
)
from streamlit_app.components.header import render_page_header  # noqa: E402
from streamlit_app.components.layout import (  # noqa: E402
    render_empty_state,
    render_section_header,
    status_pill_html,
)
from streamlit_app.components.metrics import render_kpi_row  # noqa: E402
from streamlit_app.components.tables import render_data_table  # noqa: E402
from streamlit_app.services.database import DatabaseQueryError  # noqa: E402
from streamlit_app.services.simulator_service import (  # noqa: E402
    SimulationConflictError,
    SimulationValidationError,
    ensure_simulator_schema,
    get_simulator_dashboard_snapshot,
    pause_simulator_run,
    resume_simulator_run,
    set_simulator_rate,
    start_simulator_run,
    stop_simulator_run,
)
from streamlit_app.utils.formatting import (  # noqa: E402
    format_date,
    format_number,
    format_percent,
)

render_page_header(
    eyebrow="COMMERCEPULSE · REAL-TIME ACTIVITY (SIMULATED)",
    title="Simulated Event Streaming Studio",
    subtitle=(
        "Replay historical silver.events records through the real Apache Kafka broker "
        "(topic: thelook.events.simulated) and monitor Sent, Consumed, and Processed telemetry."
    ),
    badge_label="Simulated Stream · Real Kafka Broker",
    badge_variant="violet",
)

st.info(
    "**Simulated Streaming Notice:** Events shown on this page are **replayed from the historical "
    "`silver.events` dataset** through the live Kafka broker (`thelook.events.simulated`) and tracked "
    "separately in `stream.kafka_simulator_*` tables so existing Airflow streams and "
    "`gold.fact_stream_events_hourly` remain untouched."
)

try:
    ensure_simulator_schema()
except DatabaseQueryError as exc:
    st.error(f"Could not initialize simulator database schema: {exc}")
    st.stop()


def _status_variant(status: str) -> str:
    return {
        "running": "success",
        "starting": "info",
        "paused": "warning",
        "stopping": "warning",
        "completed": "info",
        "stopped": "info",
        "error": "danger",
    }.get(status, "info")


# ---------------------------------------------------------------------------
# SIMULATOR CONTROLS
# ---------------------------------------------------------------------------
try:
    initial_snap = get_simulator_dashboard_snapshot()
except DatabaseQueryError as exc:
    st.error(f"Could not load simulator state: {exc}")
    st.stop()

active_run = initial_snap["active_run"]
latest_run = initial_snap["latest_run"]
heartbeats = initial_snap["heartbeats"]
ctrl_alive = heartbeats.get("simulator_controller", {}).get("alive", False)
cons_alive = heartbeats.get("simulator_consumer", {}).get("alive", False)

# Service Health Pills & Auto-Refresh Control
svc_col1, svc_col2, svc_col3 = st.columns([1.4, 1.4, 1.2], gap="small")
with svc_col1:
    ctrl_pill = status_pill_html(
        "Simulator Controller · Online" if ctrl_alive else "Simulator Controller · Offline",
        "success" if ctrl_alive else "danger",
    )
    st.markdown(f"<div style='padding-top:0.35rem;'>{ctrl_pill}</div>", unsafe_allow_html=True)
with svc_col2:
    cons_pill = status_pill_html(
        "Simulator Consumer · Online" if cons_alive else "Simulator Consumer · Offline",
        "success" if cons_alive else "danger",
    )
    st.markdown(f"<div style='padding-top:0.35rem;'>{cons_pill}</div>", unsafe_allow_html=True)
with svc_col3:
    refresh_choice = st.selectbox(
        "Live Telemetry Refresh",
        options=["Every 2s", "Every 5s", "Off"],
        index=0,
        key="sim_refresh_interval",
    )

if not ctrl_alive or not cons_alive:
    st.warning(
        "One or more background streaming services are offline. Start them via Docker Compose "
        "(`docker compose -f airflow/docker-compose.yaml up -d kafka-simulator kafka-consumer`) "
        "or locally via Python (`python -m depi_project.streaming.simulator_controller`)."
    )

render_section_header("Simulator Controls", "Commands are persisted to PostgreSQL for the independent controller")

with st.container(border=True):
    c_mode, c_rate, c_limit, c_opts = st.columns([1.0, 1.0, 1.0, 1.2], gap="medium")
    with c_mode:
        sim_mode_label = st.radio(
            "Simulation Mode",
            options=["Continuous Simulation", "Manual Replay"],
            horizontal=False,
            key="sim_mode_radio",
        )
        sim_mode = "continuous" if sim_mode_label == "Continuous Simulation" else "manual"

    with c_rate:
        default_rate = float(active_run["sending_rate"]) if active_run else 15.0
        sending_rate = st.number_input(
            "Sending Rate (events / sec)",
            min_value=0.5,
            max_value=500.0,
            value=min(500.0, max(0.5, default_rate)),
            step=1.0,
            key="sim_rate_input",
        )

    with c_limit:
        replay_limit = st.number_input(
            "Replay Limit (Manual Mode)",
            min_value=1,
            max_value=500000,
            value=100,
            step=25,
            disabled=(sim_mode != "manual"),
            key="sim_replay_limit_input",
        )

    with c_opts:
        wrap_around = st.checkbox(
            "Wrap to start at dataset end",
            value=True,
            disabled=(sim_mode != "continuous"),
            key="sim_wrap_checkbox",
        )
        resume_ckpt = st.checkbox(
            "Continue from last saved checkpoint",
            value=initial_snap["last_checkpoint"] is not None,
            disabled=initial_snap["last_checkpoint"] is None,
            key="sim_resume_ckpt_checkbox",
        )

    # Action Buttons
    b1, b2, b3, b4, b5 = st.columns(5, gap="small")
    has_active = active_run is not None
    cur_status = active_run["status"] if active_run else "idle"

    with b1:
        if st.button(
            "▶ Start",
            type="primary",
            width="stretch",
            disabled=has_active,
            key="sim_btn_start",
        ):
            try:
                start_simulator_run(
                    mode=sim_mode,
                    sending_rate=sending_rate,
                    replay_limit=int(replay_limit) if sim_mode == "manual" else None,
                    wrap_around=wrap_around,
                    resume_from_last_checkpoint=resume_ckpt,
                )
                st.toast("Simulation started.", icon="✅")
                st.rerun()
            except (SimulationConflictError, SimulationValidationError, DatabaseQueryError) as exc:
                st.error(str(exc))

    with b2:
        if st.button(
            "⏸ Pause",
            width="stretch",
            disabled=cur_status not in ("starting", "running"),
            key="sim_btn_pause",
        ):
            try:
                pause_simulator_run(active_run["simulation_id"] if active_run else None)
                st.toast("Pause signal sent.", icon="⏸️")
                st.rerun()
            except (SimulationValidationError, DatabaseQueryError) as exc:
                st.error(str(exc))

    with b3:
        if st.button(
            "⏯ Resume",
            width="stretch",
            disabled=cur_status != "paused",
            key="sim_btn_resume",
        ):
            try:
                resume_simulator_run(active_run["simulation_id"] if active_run else None)
                st.toast("Resume signal sent.", icon="▶️")
                st.rerun()
            except (SimulationValidationError, DatabaseQueryError) as exc:
                st.error(str(exc))

    with b4:
        if st.button(
            "⏹ Stop",
            width="stretch",
            disabled=not has_active,
            key="sim_btn_stop",
        ):
            try:
                stop_simulator_run(active_run["simulation_id"] if active_run else None)
                st.toast("Stop signal sent.", icon="⏹️")
                st.rerun()
            except (SimulationValidationError, DatabaseQueryError) as exc:
                st.error(str(exc))

    with b5:
        if st.button(
            "⚡ Apply Rate",
            width="stretch",
            disabled=not has_active,
            key="sim_btn_apply_rate",
        ):
            try:
                set_simulator_rate(
                    sending_rate=sending_rate,
                    simulation_id=active_run["simulation_id"] if active_run else None,
                )
                st.toast(f"Rate updated to {sending_rate:.1f} events/s.", icon="⚡")
                st.rerun()
            except (SimulationValidationError, DatabaseQueryError) as exc:
                st.error(str(exc))


run_every_sec = {"Every 2s": 2, "Every 5s": 5, "Off": None}[refresh_choice]


@st.fragment(run_every=run_every_sec)
def render_live_telemetry_fragment() -> None:
    """Auto-refreshing telemetry fragment displaying status, KPIs, and charts."""
    try:
        snap = get_simulator_dashboard_snapshot()
    except DatabaseQueryError as exc:
        st.error(f"Telemetry refresh error: {exc}")
        return

    run = snap["latest_run"]
    all_c = snap["all_counts"]
    run_c = snap["run_counts"]

    # -----------------------------------------------------------------------
    # SIMULATION STATUS PANEL
    # -----------------------------------------------------------------------
    render_section_header(
        "Simulation Status & Progress",
        f"Topic: {snap['topic']} · Consumer Group: {snap['consumer_group']}",
    )

    if run is None:
        render_empty_state(
            "No Simulation Runs Yet",
            "Configure Continuous Simulation or Manual Replay above and click Start to publish historical events.",
        )
    else:
        st_name = str(run["status"])
        pill_html = status_pill_html(st_name.upper(), _status_variant(st_name))
        mode_lbl = "Continuous" if run["mode"] == "continuous" else "Manual Replay"
        start_lbl = format_date(run.get("started_at"))
        upd_lbl = format_date(run.get("updated_at"))
        ckpt_lbl = str(run.get("last_event_id") or "Start of dataset")

        if run["mode"] == "manual" and run.get("replay_limit"):
            lim = int(run["replay_limit"])
            sent_n = int(run.get("sent_count") or 0)
            pct = min(1.0, sent_n / lim) if lim > 0 else 0.0
            progress_text = f"{sent_n:,} / {lim:,} events ({pct * 100:.1f}%)"
        else:
            pct = None
            progress_text = (
                f"{int(run.get('sent_count') or 0):,} events sent · Cycle #{int(run.get('cycle_number') or 1)}"
            )

        st.markdown(
            f"""
            <div class="surface-card">
                <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:0.5rem; margin-bottom:0.8rem;">
                    <div>
                        <span style="font-family:var(--font-mono); font-size:0.75rem; color:#94A3B8;">RUN ID: {html.escape(str(run['simulation_id']))}</span>
                    </div>
                    {pill_html}
                </div>
                <div style="display:grid; grid-template-columns:repeat(5, minmax(0, 1fr)); gap:0.75rem;">
                    <div>
                        <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Mode</div>
                        <div style="font-size:0.95rem; font-weight:600; color:#F1F5F9;">{html.escape(mode_lbl)}</div>
                    </div>
                    <div>
                        <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Start Time</div>
                        <div style="font-size:0.95rem; font-weight:600; color:#F1F5F9;">{html.escape(start_lbl)}</div>
                    </div>
                    <div>
                        <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Last Updated</div>
                        <div style="font-size:0.95rem; font-weight:600; color:#F1F5F9;">{html.escape(upd_lbl)}</div>
                    </div>
                    <div>
                        <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Rate</div>
                        <div style="font-size:0.95rem; font-weight:600; color:#22D3EE;">{float(run.get('sending_rate') or 0):.1f} ev/s</div>
                    </div>
                    <div>
                        <div style="font-size:0.72rem; color:#64748B; text-transform:uppercase;">Checkpoint Event ID</div>
                        <div style="font-size:0.95rem; font-weight:600; color:#C4B5FD;">{html.escape(ckpt_lbl)}</div>
                    </div>
                </div>
                <div style="margin-top:0.85rem; font-size:0.84rem; color:#CBD5E1;">
                    Progress: <strong>{html.escape(progress_text)}</strong>
                    &nbsp;·&nbsp; Current Run Pipeline:
                    Sent <strong>{run_c['total_sent_records']:,}</strong> →
                    Consumed <strong>{run_c['total_consumed_records']:,}</strong> →
                    Processed <strong>{run_c['total_processed_records']:,}</strong>
                    (In-flight: {run_c['in_flight_records']:,}, Failed: {run_c['total_failed_records']:,})
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
        if pct is not None:
            st.progress(pct, text=f"Manual Replay Progress: {progress_text}")
        if run.get("error_message"):
            st.error(f"Run error: {run['error_message']}")

    # -----------------------------------------------------------------------
    # STREAMING KPIs
    # -----------------------------------------------------------------------
    render_section_header(
        "Simulated Streaming KPIs",
        "Cumulative totals across simulated runs (distinct Sent, Consumed, and Processed stages)",
    )
    sr = snap["success_rate_pct"]
    sr_str = format_percent(sr, 2) if sr is not None else "—"
    sr_delta = (
        f"{all_c['total_failed_records']:,} failed of {all_c['total_consumed_records']:,} consumed"
        if all_c["total_consumed_records"] > 0
        else "Awaiting consumed messages"
    )

    render_kpi_row(
        [
            {
                "label": "Total Events Sent",
                "value": format_number(all_c["total_sent_records"]),
                "delta": f"{all_c['in_flight_records']:,} awaiting consumer",
                "accent": "cyan",
            },
            {
                "label": "Total Events Consumed",
                "value": format_number(all_c["total_consumed_records"]),
                "delta": "Received from Kafka broker",
                "accent": "violet",
            },
            {
                "label": "Total Events Processed",
                "value": format_number(all_c["total_processed_records"]),
                "delta": "Validated & persisted to DB",
                "accent": "emerald",
            },
            {
                "label": "Events / Minute (Live)",
                "value": format_number(snap["events_per_minute"]),
                "delta": f"5-min avg: {snap['avg_epm_5m']:.1f} ev/min",
                "accent": "amber",
            },
            {
                "label": "Processing Success Rate",
                "value": sr_str,
                "delta": sr_delta,
                "accent": "emerald",
            },
        ]
    )

    st.markdown("<div style='height:0.65rem;'></div>", unsafe_allow_html=True)

    # -----------------------------------------------------------------------
    # VISUALIZATIONS
    # -----------------------------------------------------------------------
    v1, v2 = st.columns([1.3, 1.0], gap="medium")
    with v1:
        render_chart_header(
            "Processed Events Over Time (Last 60 Minutes)",
            "Simulated stream processing throughput bucketed by minute",
        )
        tl = snap["timeline_df"]
        if tl.empty:
            render_empty_state(
                "No Recent Throughput",
                "Start the simulator to observe minute-by-minute event processing.",
            )
        else:
            fig_tl = go.Figure(
                data=[
                    go.Scatter(
                        x=tl["minute_bucket"],
                        y=tl["processed_events"],
                        mode="lines+markers",
                        name="Processed Events",
                        line=dict(color=PALETTE[0], width=2.4),
                        fill="tozeroy",
                        fillcolor="rgba(34, 211, 238, 0.1)",
                    )
                ]
            )
            style_plotly_figure(
                fig_tl, height=340, x_title="Processing Time (UTC)", y_title="Events", show_legend=False
            )
            st.plotly_chart(fig_tl, width="stretch")

    with v2:
        render_chart_header(
            "Simulated Event Type Distribution",
            "Breakdown of processed simulated events by event_type",
        )
        et = snap["event_type_df"]
        if et.empty:
            render_empty_state("No Event Types", "No simulated events recorded yet.")
        else:
            fig_et = px.bar(
                et.sort_values("processed_events", ascending=True),
                x="processed_events",
                y="event_type",
                orientation="h",
                color="event_type",
                color_discrete_sequence=PALETTE,
                text="processed_events",
            )
            fig_et.update_traces(texttemplate="%{text:,}", textposition="outside", showlegend=False)
            style_plotly_figure(
                fig_et, height=340, x_title="Processed Events", y_title=None, show_legend=False
            )
            st.plotly_chart(fig_et, width="stretch")

    render_chart_header(
        "Simulated Hourly Activity (Historical Dataset Event Hours)",
        "Aggregated in stream.kafka_simulator_hourly via shared consumer logic",
    )
    hr = snap["hourly_df"]
    if hr.empty:
        render_empty_state(
            "No Hourly Aggregates Yet",
            "Processed simulated events will populate hourly activity across event hours 0–23.",
        )
    else:
        fig_hr = px.bar(
            hr,
            x="hour",
            y="event_count",
            color="event_type",
            barmode="stack",
            color_discrete_sequence=PALETTE,
        )
        style_plotly_figure(fig_hr, height=340, x_title="Event Hour of Day (UTC)", y_title="Event Count")
        st.plotly_chart(fig_hr, width="stretch")

    t1, t2 = st.columns([1.35, 1.0], gap="medium")
    with t1:
        render_section_header("Latest Simulated Events", "Most recent 50 events tracked across Sent/Consumed/Processed")
        if snap["latest_events_df"].empty:
            render_empty_state("No Tracked Messages", "No simulated messages have been published yet.")
        else:
            render_data_table(snap["latest_events_df"], height=360)

    with t2:
        render_section_header("Recent Simulation Runs", "Audit history from stream.kafka_simulator_runs")
        if snap["recent_runs"].empty:
            render_empty_state("No Run History", "No simulation runs recorded yet.")
        else:
            render_data_table(snap["recent_runs"], height=360)


render_live_telemetry_fragment()

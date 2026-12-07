"""06 · Pipeline Monitoring — Verified Database, Airflow, dbt, Parquet & Stream Health."""

from __future__ import annotations

from pathlib import Path
import sys

import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from streamlit_app.components.header import render_page_header  # noqa: E402
from streamlit_app.components.layout import (  # noqa: E402
    render_empty_state,
    render_section_header,
    status_pill_html,
)
from streamlit_app.components.metrics import render_kpi_row  # noqa: E402
from streamlit_app.components.tables import render_data_table  # noqa: E402
from streamlit_app.services.airflow_service import (  # noqa: E402
    DAG_ID,
    check_airflow_api_status,
    get_dbt_run_metadata,
    get_parquet_staging_inventory,
    get_warehouse_inventory_and_freshness,
    parse_airflow_local_logs,
)
from streamlit_app.services.database import DatabaseQueryError  # noqa: E402
from streamlit_app.services.monitoring_service import get_data_freshness  # noqa: E402
from streamlit_app.utils.formatting import format_number  # noqa: E402

render_page_header(
    eyebrow="DATAFORGE · DATA FRESHNESS",
    title="Data Freshness Monitor & Pipeline Health",
    subtitle=(
        "Honest runtime telemetry across PostgreSQL schemas, Gold data freshness, "
        "Airflow DAG status/logs, dbt run metadata, Parquet staging, and Kafka stream cursors."
    ),
    badge_label="Verified Telemetry Only",
    badge_variant="info",
)

# Refresh button
r_col1, r_col2 = st.columns([4.5, 1.0])
with r_col2:
    if st.button("Refresh Telemetry", width="stretch"):
        st.cache_data.clear()
        st.rerun()

# ---------------------------------------------------------------------------
# 1. POSTGRESQL & AIRFLOW HEALTH
# ---------------------------------------------------------------------------
warehouse = get_warehouse_inventory_and_freshness()
db_health = warehouse["health"]
airflow_api = check_airflow_api_status()
runs_df, tasks_df = parse_airflow_local_logs()
dbt_meta = get_dbt_run_metadata()
parquet_df = get_parquet_staging_inventory()

gold_count = (
    int((warehouse["inventory"]["schema"] == "gold").sum())
    if db_health.get("connected") and not warehouse["inventory"].empty
    else 0
)

render_kpi_row(
    [
        {
            "label": "PostgreSQL Status",
            "value": "Connected" if db_health.get("connected") else "Offline",
            "delta": (
                f"{db_health['database']} · {db_health['latency_ms']} ms"
                if db_health.get("connected")
                else str(db_health.get("error", "Connection error"))[:45]
            ),
            "accent": "emerald" if db_health.get("connected") else "amber",
        },
        {
            "label": "Airflow REST API",
            "value": "Reachable" if airflow_api["api_available"] else "Offline (Limited View)",
            "delta": f"Target: {airflow_api['url']}",
            "accent": "cyan" if airflow_api["api_available"] else "amber",
        },
        {
            "label": "Gold Schema Objects",
            "value": format_number(gold_count),
            "delta": f"Schemas: {', '.join(warehouse.get('schemas', [])) or 'N/A'}",
            "accent": "violet",
        },
        {
            "label": "dbt Last Run",
            "value": (dbt_meta["generated_at"][:19].replace("T", " ") + " UTC")
            if dbt_meta.get("generated_at")
            else "Unknown",
            "delta": f"{len(dbt_meta.get('results', []))} mart models tracked",
            "accent": "cyan",
        },
    ]
)

st.markdown("<div style='height:0.65rem;'></div>", unsafe_allow_html=True)

# ---------------------------------------------------------------------------
# 2. AIRFLOW OBSERVABILITY (HONEST LIVE API VS LOCAL LOGS)
# ---------------------------------------------------------------------------
render_section_header(
    f"Apache Airflow · DAG `{DAG_ID}`",
    "Live API probe with local task log inspection fallback",
)

if airflow_api["api_available"]:
    st.markdown(
        status_pill_html("Live Airflow Webserver API Reachable", "success"),
        unsafe_allow_html=True,
    )
    st.json(airflow_api["health"])
else:
    st.warning(
        f"**Limited Monitoring Mode — Airflow REST API is currently offline/unreachable** at "
        f"`{airflow_api['url']}` (`{airflow_api['error']}`). Live scheduler/webserver status cannot be "
        f"verified until the Docker Airflow stack (`airflow/docker-compose.yaml`) is started. "
        f"Below are the **verified historical execution logs** found on disk in `airflow/logs/`."
    )

if runs_df.empty:
    render_empty_state(
        "No Local Airflow Run Logs Found",
        f"No run directories found under airflow/logs/dag_id={DAG_ID}.",
    )
else:
    a1, a2 = st.columns([1.25, 1.0], gap="medium")
    with a1:
        render_data_table(runs_df, height=340)
    with a2:
        chosen_run = st.selectbox(
            "Inspect Task Statuses for Logged Run",
            options=runs_df["run_id"].tolist(),
            index=0,
        )
        run_tasks = tasks_df[tasks_df["run_id"] == chosen_run]
        render_data_table(
            run_tasks[["task_id", "status", "attempt", "start_date", "end_date"]],
            height=290,
        )

# ---------------------------------------------------------------------------
# 3. DATA FRESHNESS, STREAM STATE & WAREHOUSE INVENTORY
# ---------------------------------------------------------------------------
if db_health.get("connected"):
    render_section_header(
        "Per-object freshness across Bronze, Silver, Gold, and dbt",
        "Airflow stage completion is used only as a labeled freshness proxy where available",
    )
    try:
        freshness_df = get_data_freshness(tasks_df)
    except (DatabaseQueryError, OSError, ValueError) as exc:
        freshness_df = None
        st.error(f"Could not evaluate the available freshness signals: {exc}")
    if freshness_df is not None and not freshness_df.empty:
        layer_counts = freshness_df.groupby(["schema", "status"]).size().unstack(fill_value=0)
        st.dataframe(layer_counts.reset_index(), width="stretch", hide_index=True)
        st.dataframe(freshness_df, width="stretch", hide_index=True)
        stale_count = int((freshness_df["status"] == "Stale").sum())
        unknown_count = int((freshness_df["status"] == "Unknown").sum())
        if stale_count:
            st.warning(f"{stale_count} object(s) have a stale or failed latest stage signal.")
        if unknown_count:
            st.info(f"{unknown_count} object(s) have no reliable update timestamp. In particular, this DAG does not record Bronze table ingestion times.")

    render_section_header("Business event time (not load time) & Kafka stream state", "Source event timestamps are not interpreted as table-update timestamps.")
    fresh = warehouse["freshness"]
    f_col1, f_col2 = st.columns([1.0, 1.1], gap="medium")
    with f_col1:
        fresh_rows = [
            {"business event": "gold.fact_sales · max order date", "latest event time": fresh["max_order_date"]},
            {"business event": "gold.fact_events · max event_ts", "latest event time": fresh["max_event_ts"]},
            {"business event": "silver.orders · max source created_at", "latest event time": fresh["max_silver_order_ts"]},
            {"business event": "bronze.orders · max source created_at", "latest event time": fresh["max_bronze_order_ts"]},
        ]
        st.dataframe(fresh_rows, width="stretch", hide_index=True)

    with f_col2:
        stream_df = warehouse["stream_state"]
        if stream_df.empty:
            render_empty_state("No Stream State", "stream.state table is empty.")
        else:
            render_data_table(stream_df, height=185)

    render_section_header(
        "Database Object Inventory (Bronze · Silver · Gold · Stream)",
        "Exact live row counts",
    )
    inv_df = warehouse["inventory"]
    schema_filter = st.multiselect(
        "Filter schemas",
        options=sorted(inv_df["schema"].unique().tolist()),
        default=["gold", "silver", "bronze", "stream"],
    )
    filtered_inv = inv_df[inv_df["schema"].isin(schema_filter)] if schema_filter else inv_df
    render_data_table(filtered_inv, height=380)

# ---------------------------------------------------------------------------
# 4. DBT & PARQUET STAGING ARTIFACTS
# ---------------------------------------------------------------------------
d1, d2 = st.columns(2, gap="medium")
with d1:
    render_section_header("dbt Mart Run Results", "depi_dbt/depi_analytics_new/target/run_results.json")
    if dbt_meta["available"] and not dbt_meta["results"].empty:
        render_data_table(dbt_meta["results"], height=320)
    else:
        render_empty_state("No dbt Artifacts", "target/run_results.json was not found.")

with d2:
    render_section_header("Parquet Staging Files", "cleaned_data/*.parquet")
    if not parquet_df.empty:
        render_data_table(parquet_df, height=320)
    else:
        render_empty_state("No Parquet Files", "cleaned_data directory has no parquet files.")

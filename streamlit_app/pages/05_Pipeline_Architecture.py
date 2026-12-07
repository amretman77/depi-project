"""05 · Pipeline Architecture — End-to-End Medallion, Streaming, dbt & ML Topology."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sys

import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from streamlit_app.components.header import render_page_header  # noqa: E402
from streamlit_app.components.layout import render_section_header  # noqa: E402
from streamlit_app.components.tables import render_data_table  # noqa: E402
from streamlit_app.services.airflow_service import get_warehouse_inventory_and_freshness  # noqa: E402
from streamlit_app.services.monitoring_service import (  # noqa: E402
    SILVER_GOLD_EDGES,
    get_lineage_metadata,
)

render_page_header(
    eyebrow="DATAFORGE · DATA LINEAGE",
    title="Data Lineage & Pipeline Architecture",
    subtitle=(
        "Interactive topology of the DEPI data platform — from raw PostgreSQL Bronze tables "
        "through Parquet staging, Silver incremental loading, Gold Galaxy Schema, dbt marts, "
        "and ML inference."
    ),
    badge_label="PostgreSQL · Airflow · dbt · ML",
    badge_variant="info",
)

lineage = get_lineage_metadata()
render_section_header("Verified execution and data flow", "Task order is read from the Airflow DAG; model dependencies are parsed from dbt SQL.")
st.graphviz_chart(
    """digraph DataForgeFlow {
      graph [rankdir=LR, bgcolor="transparent", pad="0.18", nodesep="0.28", ranksep="0.55"];
      node [shape=box, style="rounded,filled", color="#29415b", fontcolor="#e5effa", fillcolor="#101e30", fontname="sans-serif", fontsize=10, margin="0.14,0.10"];
      edge [color="#39aee8", fontcolor="#91a9c1", fontname="sans-serif", fontsize=8, arrowsize=0.65];
      bronze [label="Bronze\nsource tables"];
      airflow_clean [label="Airflow\ncleaning notebooks"];
      parquet [label="cleaned_data/*.parquet\nquality gate"];
      silver [label="Silver\nincremental tables"];
      gold [label="Gold\ndimensions + facts"];
      dbt [label="dbt run + tests\nGold views"];
      ml [label="ML predictions\nfrom Gold inputs"];
      bronze -> airflow_clean [label="notebook SELECT"];
      airflow_clean -> parquet [label="clean / validate"];
      parquet -> silver [label="load_silver"];
      silver -> gold [label="gold ETL SQL"];
      gold -> dbt [label="sources + refs"];
      gold -> ml [label="Gold data loader"];
    }""",
    width="stretch",
)
st.caption("The ML prediction runner reads Gold objects directly. Gold table dependencies are described by sql/gold/galaxy_schema_etl.sql; dbt dependencies below come from source() and ref() calls.")
with st.expander("Airflow orchestration order"):
    st.code(
        "notebook tasks → check_parquet_files → load_silver → gold → dbt_run → dbt_test → ml_ensure_models → ml_predict",
        language="text",
    )
    st.caption("This ordering follows the task dependency chain in airflow/dags/depi_etl_dag.py; the DAG does not define a Bronze database load task.")

render_section_header("Bronze → notebook → Parquet → Silver", "Notebook names come from the DAG and Silver table names from the incremental loader map.")
st.dataframe(
    [{"Bronze source": f"bronze.{name}", "Airflow notebook": f"{name}.ipynb" if name in lineage["notebooks"] else "Not listed in DAG", "Parquet output": f"cleaned_data/{name}.parquet", "Silver destination": f"silver.{name}"} for name in lineage["silver_tables"]],
    width="stretch", hide_index=True,
)

render_section_header("Silver → Gold transformation inputs", "Relationships are based on FROM/JOIN sources in sql/gold/galaxy_schema_etl.sql.")
st.dataframe([{"upstream": source, "downstream": target} for source, target in SILVER_GOLD_EDGES], width="stretch", hide_index=True)

render_section_header("dbt model dependencies", "Direct relationships are extracted from the selected model's SQL.")
if not lineage["models"]:
    st.info("No dbt SQL models were found in the configured models directory.")
else:
    selected_model = st.selectbox("Model", sorted(lineage["models"]), format_func=lambda name: f"gold.{name}")
    direct = lineage["models"][selected_model]
    dependency_rows = ([{"type": "source", "relation": f"{schema}.{table}"} for schema, table in direct["sources"]]
                      + [{"type": "ref", "relation": f"gold.{name}"} for name in direct["refs"]])
    if dependency_rows:
        st.dataframe(dependency_rows, width="stretch", hide_index=True)
    else:
        st.info("The selected SQL model has no source() or ref() dependencies.")

    graph_nodes: set[str] = set()
    graph_edges: set[tuple[str, str]] = set()
    visited: set[str] = set()

    def collect_model_dependencies(model_name: str) -> None:
        if model_name in visited or model_name not in lineage["models"]:
            return
        visited.add(model_name)
        target = f"gold.{model_name}"
        graph_nodes.add(target)
        for source_schema, source_table in lineage["models"][model_name]["sources"]:
            source = f"{source_schema}.{source_table}"
            graph_nodes.add(source)
            graph_edges.add((source, target))
        for upstream_model in lineage["models"][model_name]["refs"]:
            source = f"gold.{upstream_model}"
            graph_nodes.add(source)
            graph_edges.add((source, target))
            collect_model_dependencies(upstream_model)

    collect_model_dependencies(selected_model)
    dot_lines = [
        'digraph DbTLineage { graph [rankdir=LR,bgcolor="transparent",pad="0.2",nodesep="0.32",ranksep="0.6"];',
        'node [shape=box,style="rounded,filled",color="#29415b",fontcolor="#e5effa",fillcolor="#101e30",fontname="sans-serif",fontsize=10,margin="0.14,0.1"];',
        'edge [color="#39aee8",arrowsize=0.65];',
    ]
    node_ids = {node: "n" + hashlib.sha1(node.encode("utf-8")).hexdigest()[:12] for node in graph_nodes}
    for node in sorted(graph_nodes):
        fill = "#17354d" if node.startswith("gold.vw_") else "#101e30"
        dot_lines.append(f"{node_ids[node]} [label={json.dumps(node)},fillcolor=\"{fill}\"];")
    for source, target in sorted(graph_edges):
        dot_lines.append(f"{node_ids[source]} -> {node_ids[target]};")
    dot_lines.append("}")
    render_section_header("Selected model upstream graph", "Includes recursively referenced dbt models and their declared source tables.")
    st.graphviz_chart("\n".join(dot_lines), width="stretch")

# ---------------------------------------------------------------------------
# LAYER RESPONSIBILITY MATRIX
# ---------------------------------------------------------------------------
render_section_header("Layer Responsibilities & Technology Stack", "Verified from repository source")

c1, c2, c3 = st.columns(3, gap="medium")
with c1:
    st.markdown(
        """
        <div class="arch-card">
            <div class="arch-layer-num">LAYER 01 · INGESTION &amp; BRONZE</div>
            <div class="arch-layer-title">Raw Operational Landing</div>
            <div class="arch-layer-tech">PostgreSQL · bronze schema · depi_project.etl.bronze</div>
            <div class="arch-layer-desc">
                Faithful copy of source e-commerce tables: <code>users</code>, <code>orders</code>,
                <code>order_items</code>, <code>products</code>, <code>inventory_items</code>,
                <code>distribution_centers</code>, and <code>events</code>. Never mutated in place.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
with c2:
    st.markdown(
        """
        <div class="arch-card">
            <div class="arch-layer-num">LAYER 02 · CLEANING &amp; PARQUET</div>
            <div class="arch-layer-title">Notebooks, Validation &amp; Staging</div>
            <div class="arch-layer-tech">Airflow · Papermill · Pandas · PyArrow · Parquet</div>
            <div class="arch-layer-desc">
                DAG <code>depi_notebooks_to_silver</code> executes 7 cleaning notebooks daily at 02:00 Cairo time,
                runs <code>check.py</code> quality checks, and writes replayable <code>cleaned_data/*.parquet</code> files.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
with c3:
    st.markdown(
        """
        <div class="arch-card">
            <div class="arch-layer-num">LAYER 03 · SILVER</div>
            <div class="arch-layer-title">Conformed Incremental Tables</div>
            <div class="arch-layer-tech">PostgreSQL · silver schema · etl.silver.load_script</div>
            <div class="arch-layer-desc">
                Deduplicates on primary key and appends only rows strictly above <code>MAX(pk)</code> inside
                atomic transactions, preserving idempotency across re-runs.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

st.markdown("<div style='height:0.85rem;'></div>", unsafe_allow_html=True)

c4, c5, c6 = st.columns(3, gap="medium")
with c4:
    st.markdown(
        """
        <div class="arch-card">
            <div class="arch-layer-num">LAYER 04 · GOLD GALAXY SCHEMA</div>
            <div class="arch-layer-title">Dimensional Warehouse</div>
            <div class="arch-layer-tech">PostgreSQL · gold schema · sql/gold/galaxy_schema_etl.sql</div>
            <div class="arch-layer-desc">
                Conformed dimensions (<code>dim_date</code>, <code>dim_user</code>, <code>dim_product</code>,
                <code>dim_location</code>, <code>dim_distribution_center</code>, <code>dim_event_profile</code>)
                shared by <code>fact_sales</code>, <code>fact_inventory</code>, and <code>fact_events</code>.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
with c5:
    st.markdown(
        """
        <div class="arch-card">
            <div class="arch-layer-num">LAYER 05 · DBT ANALYTICS MARTS</div>
            <div class="arch-layer-title">Curated Gold SQL Views &amp; Tests</div>
            <div class="arch-layer-tech">dbt-postgres · depi_analytics_new · 10 views</div>
            <div class="arch-layer-desc">
                dbt materializes 10 analytical views in <code>gold</code> (<code>vw_orders</code>,
                <code>vw_monthly_sales</code>, <code>vw_customer_activity</code>,
                <code>vw_customer_segments</code>, and more) and enforces schema/referential tests.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
with c6:
    st.markdown(
        """
        <div class="arch-card">
            <div class="arch-layer-num">LAYER 06 · CONSUMPTION &amp; ML</div>
            <div class="arch-layer-title">BI Studio &amp; Saved ML Pipelines</div>
            <div class="arch-layer-tech">Streamlit · Plotly · scikit-learn · MLflow · skops/joblib</div>
            <div class="arch-layer-desc">
                <code>depi_project.etl.gold.load_ml_datasets()</code> feeds Churn Classification (Logistic Regression),
                Monthly Revenue &amp; Profit Forecasting (LR + RF), and RFM K-Means Segmentation (K=4).
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

# Live schema summary table
render_section_header("Live Warehouse Layer Footprint", "Verified row counts per schema")
inv_payload = get_warehouse_inventory_and_freshness()
if inv_payload.get("health", {}).get("connected") and not inv_payload["inventory"].empty:
    inv_df = inv_payload["inventory"]
    summary = (
        inv_df.groupby(["schema", "object_type"])
        .agg(objects=("object_name", "count"), total_rows=("row_count", "sum"))
        .reset_index()
        .sort_values(["schema", "object_type"])
    )
    render_data_table(summary, height="auto")

import sys
from pathlib import Path

import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
import data_loader as dl

st.set_page_config(
    page_title="DEPI E-Commerce Warehouse Explorer",
    page_icon=None,
    layout="wide",
)

SECTIONS = [
    "Overview",
    "Data Dictionary",
    "Data Quality",
    "EDA & Reports",
    "Churn Prediction Demo",
]

st.sidebar.title("DEPI Warehouse Explorer")
section = st.sidebar.radio("Navigate", SECTIONS, label_visibility="collapsed")
st.sidebar.markdown("---")
st.sidebar.caption(
    "Reads only local files: `cleaned_data/*.parquet`, "
    "`validation/reports/*.csv` and `reports/*.png`."
)

st.title("DEPI E-Commerce Data Warehouse")
st.caption(
    "A simple tour of the cleaned data, its quality checks, the ML reports, "
    "and a live customer churn prediction demo."
)

if not dl.data_available():
    st.error(
        "No parquet files found in `cleaned_data/`. Run the cleaning notebooks "
        "first so the GUI has data to show."
    )
    st.stop()


def render_overview() -> None:
    inventory = dl.get_table_inventory()
    total_rows = int(inventory["Rows"].sum())

    c1, c2, c3 = st.columns(3)
    c1.metric("Cleaned records", f"{total_rows:,}")
    c2.metric("Tables", f"{len(inventory)}")
    c3.metric("Layers", "Bronze -> Silver -> Gold")

    st.markdown(
        """
### What this project is

This is an end-to-end **ETL pipeline** for a fictional e-commerce platform,
built with the **medallion architecture**:

- **Bronze** - raw operational data loaded as-is.
- **Silver** - cleaned, typed, deduplicated tables (incremental loads with watermarks).
- **Gold** - an analytics-ready **galaxy schema**: 3 fact tables and 6 dimensions.

The cleaned tables below are the Silver-layer parquet outputs. From them, the
Gold layer models sales, inventory and browsing events, and the ML notebook
uses the Gold tables to predict whether a customer stays **active**.
"""
    )

    st.subheader("Dataset inventory")
    st.dataframe(
        inventory,
        width="stretch",
        hide_index=True,
        column_config={
            "Rows": st.column_config.NumberColumn(format="%d"),
            "Columns": st.column_config.NumberColumn(format="%d"),
        },
    )

    st.markdown(
        """
### How to read this data

- `events` is by far the largest table (browsing behaviour) and has no
  guaranteed customer link: about 46% of rows have a null `user_id`
  (anonymous visitors).
- `orders` and `order_items` are the **sales grain**: one order can contain
  several line items, so revenue is summed from `order_items.sale_price`.
- Nullable timestamps are expected, not errors: `returned_at`, `shipped_at`,
  `delivered_at` and `sold_at` are only filled when the event happened.
- `customer_activity` is **derived**: it summarises each customer's first/last
  order and recency, and defines the churn label used by the ML notebook.
"""
    )


def render_data_dictionary() -> None:
    st.markdown(
        "Pick a table to see its columns, data types and a plain-language "
        "description of what each column means."
    )
    table = st.selectbox("Table", list(dl.TABLE_META.keys()))
    st.caption(dl.TABLE_META[table]["desc"])

    schema = dl.get_schema(table)
    st.dataframe(schema, width="stretch", hide_index=True)

    st.subheader("Sample rows")
    st.dataframe(dl.get_sample(table), width="stretch", hide_index=True)


def render_data_quality() -> None:
    schema = dl.get_validation("schema_report.csv")
    pk = dl.get_validation("primary_key_report.csv")
    fk = dl.get_validation("foreign_key_report.csv")
    missing = dl.get_validation("missing_values_report.csv")

    schema_ok = int(schema["schema_valid"].sum()) if not schema.empty else 0
    pk_ok = int(pk["pk_valid"].sum()) if not pk.empty else 0
    fk_ok = int(fk["fk_valid"].sum()) if not fk.empty else 0
    fk_orphans = int(fk["orphan_count"].sum()) if not fk.empty else 0

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Schema checks", f"{schema_ok}/{len(schema)}")
    c2.metric("Primary keys valid", f"{pk_ok}/{len(pk)}")
    c3.metric("Foreign keys valid", f"{fk_ok}/{len(fk)}")
    c4.metric("Orphan FK rows", f"{fk_orphans}")

    tabs = st.tabs(["Schema", "Primary keys", "Foreign keys", "Missing values"])

    with tabs[0]:
        st.markdown(
            "Checks that each table contains the expected columns. "
            "A table can be marked invalid only because it has an **extra** "
            "column (for example the derived `available` flag in "
            "`inventory_items`), not because data is missing."
        )
        st.dataframe(schema, width="stretch", hide_index=True)

    with tabs[1]:
        st.markdown(
            "Checks that every primary key is present and unique "
            "(0 nulls and 0 duplicates means the key is reliable)."
        )
        st.dataframe(pk, width="stretch", hide_index=True)

    with tabs[2]:
        st.markdown(
            "Checks referential integrity: every foreign key must point to an "
            "existing parent row. 0 orphans means the relationships are sound."
        )
        st.dataframe(fk, width="stretch", hide_index=True)

    with tabs[3]:
        st.markdown(
            "Missing values are reported per column. Most are **business-expected** "
            "nullable timestamps or anonymous events, not data corruption."
        )
        only_missing = st.toggle("Show only columns with missing values", value=True)
        if not missing.empty and only_missing:
            missing = missing[missing["missing_count"] > 0].sort_values(
                "missing_percentage", ascending=False
            )
        st.dataframe(
            missing,
            width="stretch",
            hide_index=True,
            column_config={
                "missing_count": st.column_config.NumberColumn(format="%d"),
                "missing_percentage": st.column_config.NumberColumn(format="%.2f%%"),
            },
        )


def render_reports() -> None:
    st.markdown(
        "These charts were generated by the **customer churn prediction** work. "
        "The target is `is_active`: 1 if the customer ordered within the 365 days "
        "before `2022-06-08`, otherwise 0. Features are built only from data "
        "before `2021-06-08` to avoid leakage. The **Improved Model** section adds "
        "event behaviour, returns, order trends and derived ratios."
    )

    for section in ["EDA", "Model Evaluation", "Improved Model"]:
        st.subheader(section)
        items = [r for r in dl.REPORTS_META if r["section"] == section]
        cols = st.columns(2)
        for index, item in enumerate(items):
            path = dl.REPORTS / item["file"]
            with cols[index % 2]:
                st.markdown(f"**{item['title']}**")
                if path.exists():
                    st.image(str(path), width="stretch")
                else:
                    st.info(f"Missing image: `reports/{item['file']}`")
                st.caption(item["caption"])


def render_churn_demo() -> None:
    st.markdown(
        f"""
This demo uses the **improved churn model** (tuned HistGradientBoosting) built
from the local parquet files. It adds event behaviour, returns, order trends
and derived ratios on top of the original customer aggregates.

- Reference date: **{dl.REFERENCE_DATE.date()}**
- Feature cutoff: **{dl.FEATURE_CUTOFF.date()}** (no feature sees the label window)
- Label: **1 = active** if the customer ordered in the 365 days before the
  reference date, otherwise **0**
- The model is trained by `scripts/train_churn_model.py` and saved to `models/`.
"""
    )

    try:
        bundle = dl.load_churn_model()
    except Exception as exc:
        st.error(f"Could not load the churn model: {exc}")
        return

    metrics = dl.load_improved_metrics()
    if metrics:
        best_name = metrics.get("best_model", "model")
        best = metrics.get("models", {}).get(best_name, {}).get("test", {})
        c1, c2, c3, c4, c5, c6 = st.columns(6)
        c1.metric("Customers", f"{metrics.get('n_customers', 0):,}")
        c2.metric("Active share", f"{metrics.get('active_share', 0):.1%}")
        c3.metric("ROC-AUC", f"{best.get('roc_auc', 0):.3f}")
        c4.metric("PR-AUC", f"{best.get('pr_auc', 0):.3f}")
        c5.metric("Balanced acc", f"{best.get('balanced_accuracy', 0):.3f}")
        c6.metric("Macro-F1", f"{best.get('macro_f1', 0):.3f}")
        st.caption(
            f"Best model: {best_name} | threshold = "
            f"{metrics.get('best_threshold', 0):.2f} | test set = "
            f"{metrics.get('n_test', 0):,} customers | "
            f"{metrics.get('n_features', 0)} features"
        )

        with st.expander("Model comparison and feature importance"):
            rows = []
            for name, res in metrics.get("models", {}).items():
                test = res.get("test", {})
                rows.append(
                    {
                        "Model": name,
                        "OOF ROC-AUC": round(res.get("oof_roc_auc", 0), 4),
                        "Test ROC-AUC": round(test.get("roc_auc", 0), 4),
                        "Test PR-AUC": round(test.get("pr_auc", 0), 4),
                        "Balanced Acc": round(test.get("balanced_accuracy", 0), 4),
                        "Macro-F1": round(test.get("macro_f1", 0), 4),
                        "Recall@10%": round(
                            res.get("recall_at_10pct", {}).get("recall", 0), 4
                        ),
                    }
                )
            st.dataframe(pd.DataFrame(rows).set_index("Model"), width="stretch")

            importance = pd.DataFrame(metrics.get("feature_importance", []))
            if not importance.empty:
                top = importance.head(12).set_index("Feature")["Importance"]
                st.bar_chart(top)
                st.dataframe(
                    importance.head(12),
                    width="stretch",
                    hide_index=True,
                    column_config={
                        "Importance": st.column_config.NumberColumn(format="%.4f")
                    },
                )
    else:
        st.info(
            "Full metrics not found. Run `uv run python scripts/train_churn_model.py` "
            "to generate them."
        )

    defaults = bundle.get("defaults", {})
    stats = bundle.get("stats", {})
    threshold = float(bundle.get("threshold", 0.5))

    def clamp(value, low, high):
        return max(low, min(high, value))

    def as_int(value, fallback):
        try:
            return int(round(float(value)))
        except (TypeError, ValueError):
            return fallback

    gender_values = stats.get("gender", {}).get("values", ["F", "M"])
    gender_default = defaults.get("gender", gender_values[0])
    gender_index = (
        gender_values.index(gender_default) if gender_default in gender_values else 0
    )
    source_values = stats.get("traffic_source", {}).get("values", ["Organic"])
    source_default = defaults.get("traffic_source", source_values[0])
    source_index = (
        source_values.index(source_default) if source_default in source_values else 0
    )

    st.subheader("Score a customer")
    st.caption(
        "Features you do not see here are filled with the training-set median "
        "(or mode), so the score reflects a typical customer with your overrides."
    )

    with st.form("churn_form"):
        st.markdown("**Customer profile**")
        left, middle, right = st.columns(3)

        with left:
            age = st.slider(
                "Age", 12, 70, as_int(clamp(defaults.get("age", 41), 12, 70), 41)
            )
            gender = st.selectbox("Gender", gender_values, index=gender_index)
            traffic_source = st.selectbox(
                "Acquisition source", source_values, index=source_index
            )

        with middle:
            total_orders = st.number_input(
                "Total orders",
                1,
                100,
                as_int(clamp(defaults.get("total_orders", 1), 1, 100), 1),
            )
            total_items = st.number_input(
                "Total items",
                1,
                500,
                as_int(clamp(defaults.get("total_items", 2), 1, 500), 2),
            )
            total_revenue = st.number_input(
                "Total revenue",
                0.0,
                10000.0,
                float(clamp(defaults.get("total_revenue", 100), 0, 10000)),
                step=10.0,
            )

        with right:
            avg_order_value = st.number_input(
                "Average order value",
                0.0,
                5000.0,
                float(clamp(defaults.get("avg_order_value", 80), 0, 5000)),
                step=5.0,
            )
            total_profit = st.number_input(
                "Total profit",
                -5000.0,
                10000.0,
                float(clamp(defaults.get("total_profit", 30), -5000, 10000)),
                step=5.0,
            )
            distinct_categories = st.slider(
                "Distinct categories bought",
                1,
                26,
                as_int(clamp(defaults.get("distinct_categories", 2), 1, 26), 2),
            )
            distinct_departments = st.slider(
                "Distinct departments bought",
                1,
                2,
                as_int(clamp(defaults.get("distinct_departments", 1), 1, 2), 1),
            )

        st.markdown("**Order timing**")
        left, middle, right = st.columns(3)
        with left:
            recency = st.slider(
                "Days since last order",
                0,
                1200,
                as_int(clamp(defaults.get("recency", 200), 0, 1200), 200),
            )
        with middle:
            tenure_days = st.slider(
                "Tenure (days since first order)",
                0,
                1300,
                as_int(clamp(defaults.get("tenure_days", 300), 0, 1300), 300),
            )
        with right:
            customer_lifetime_days = st.slider(
                "Customer lifetime (days)",
                0,
                1300,
                as_int(
                    clamp(defaults.get("customer_lifetime_days", 100), 0, 1300), 100
                ),
            )

        with st.expander("Advanced behavioural features (events, returns, trends)"):
            c1, c2, c3 = st.columns(3)
            with c1:
                n_events = st.number_input(
                    "Number of events",
                    0,
                    5000,
                    as_int(clamp(defaults.get("n_events", 0), 0, 5000), 0),
                )
                n_sessions = st.number_input(
                    "Number of sessions",
                    0,
                    2000,
                    as_int(clamp(defaults.get("n_sessions", 0), 0, 2000), 0),
                )
                ev_cart = st.number_input(
                    "Cart events",
                    0,
                    2000,
                    as_int(clamp(defaults.get("ev_cart", 0), 0, 2000), 0),
                )
            with c2:
                ev_purchase = st.number_input(
                    "Purchase events",
                    0,
                    1000,
                    as_int(clamp(defaults.get("ev_purchase", 0), 0, 1000), 0),
                )
                event_recency = st.slider(
                    "Days since last event",
                    0,
                    1200,
                    as_int(clamp(defaults.get("event_recency", 200), 0, 1200), 200),
                )
                return_rate = st.slider(
                    "Return rate",
                    0.0,
                    1.0,
                    float(clamp(defaults.get("return_rate", 0.0), 0.0, 1.0)),
                    step=0.01,
                )
            with c3:
                cancel_rate = st.slider(
                    "Cancel rate",
                    0.0,
                    1.0,
                    float(clamp(defaults.get("cancel_rate", 0.0), 0.0, 1.0)),
                    step=0.01,
                )
                orders_last_180d = st.number_input(
                    "Orders in last 180d",
                    0,
                    20,
                    as_int(clamp(defaults.get("orders_last_180d", 0), 0, 20), 0),
                )
                orders_prev_180d = st.number_input(
                    "Orders in previous 180d",
                    0,
                    20,
                    as_int(clamp(defaults.get("orders_prev_180d", 0), 0, 20), 0),
                )

        submitted = st.form_submit_button("Predict")

    if submitted:
        inputs = dict(defaults)
        inputs.update(
            {
                "age": age,
                "gender": gender,
                "traffic_source": traffic_source,
                "total_orders": total_orders,
                "total_items": total_items,
                "total_revenue": total_revenue,
                "avg_order_value": avg_order_value,
                "total_profit": total_profit,
                "distinct_categories": distinct_categories,
                "distinct_departments": distinct_departments,
                "recency": recency,
                "tenure_days": tenure_days,
                "customer_lifetime_days": customer_lifetime_days,
                "n_events": n_events,
                "n_sessions": n_sessions,
                "ev_cart": ev_cart,
                "ev_purchase": ev_purchase,
                "event_recency": event_recency,
                "return_rate": return_rate,
                "cancel_rate": cancel_rate,
                "orders_last_180d": orders_last_180d,
                "orders_prev_180d": orders_prev_180d,
            }
        )
        prob_active = dl.predict_active_probability(bundle, inputs)
        prob_churn = 1 - prob_active
        is_active = prob_active >= threshold

        r1, r2, r3 = st.columns(3)
        r1.metric("Probability active", f"{prob_active:.1%}")
        r2.metric("Probability not active / churn", f"{prob_churn:.1%}")
        r3.metric("Decision threshold", f"{threshold:.2f}")
        st.progress(clamp(prob_active, 0.0, 1.0))

        if is_active:
            st.success(
                "Prediction: ACTIVE - this customer is likely to order again "
                "within the next year."
            )
        else:
            st.warning(
                "Prediction: NOT ACTIVE - this customer is likely to churn and "
                "may be a good retention target."
            )


renderer = {
    "Overview": render_overview,
    "Data Dictionary": render_data_dictionary,
    "Data Quality": render_data_quality,
    "EDA & Reports": render_reports,
    "Churn Prediction Demo": render_churn_demo,
}
renderer[section]()


import json
import sys
from pathlib import Path

import joblib
import pandas as pd
import pyarrow.parquet as pq
import streamlit as st
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.model_selection import train_test_split

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from depi_project.ml.features import (  # noqa: E402
    CATEGORICAL_FEATURES,
    FEATURE_CUTOFF,
    FEATURES,
    NUMERIC_FEATURES,
    REFERENCE_DATE,
    TARGET,
    build_features,
)
from depi_project.ml.train import make_histgb  # noqa: E402

CLEANED = ROOT / "cleaned_data"
REPORTS = ROOT / "reports"
VALIDATION = ROOT / "validation" / "reports"
MODELS = ROOT / "models"

TABLE_META = {
    "users": {
        "layer": "Source / Silver",
        "desc": "Customer profiles and demographics (one row per customer).",
    },
    "products": {
        "layer": "Source / Silver",
        "desc": "Product catalog with cost, retail price, category and department.",
    },
    "orders": {
        "layer": "Source / Silver",
        "desc": "Customer orders with lifecycle timestamps and status.",
    },
    "order_items": {
        "layer": "Source / Silver",
        "desc": "Individual line items inside each order (the sales grain).",
    },
    "inventory_items": {
        "layer": "Source / Silver",
        "desc": "Physical inventory units and whether/when they were sold.",
    },
    "events": {
        "layer": "Source / Silver",
        "desc": "Browsing and interaction events (the largest table).",
    },
    "distribution_centers": {
        "layer": "Source / Silver",
        "desc": "Warehouse / distribution-center locations.",
    },
    "customer_activity": {
        "layer": "Derived",
        "desc": "Per-customer first/last order dates and recency (feeds the churn label).",
    },
}

COLUMN_DOCS = {
    "users": {
        "id": "Customer identifier (primary key).",
        "full_name": "Customer full name.",
        "email": "Customer email address.",
        "age": "Customer age in years.",
        "gender": "Customer gender (M / F).",
        "state": "State / prefecture of the address.",
        "street_address": "Street address line.",
        "postal_code": "Postal / ZIP code.",
        "city": "City of the address.",
        "country": "Country of the address.",
        "traffic_source": "Acquisition channel (Facebook, Search, Email, Display, Organic).",
        "created_at": "Timestamp when the customer account was created.",
    },
    "products": {
        "id": "Product identifier (primary key).",
        "cost": "Wholesale / acquisition cost of the product.",
        "category": "Product category (e.g. Clothing, Accessories).",
        "name": "Product name.",
        "brand": "Product brand.",
        "retail_price": "Listed retail price.",
        "department": "High-level department (e.g. Men, Women).",
        "distribution_center_id": "Distribution center that stocks the product.",
    },
    "orders": {
        "order_id": "Order identifier (primary key).",
        "user_id": "Customer who placed the order (FK -> users.id).",
        "status": "Order lifecycle status (Complete, Returned, Cancelled, ...).",
        "created_at": "Timestamp when the order was placed.",
        "returned_at": "Timestamp of return, if returned (mostly null).",
        "shipped_at": "Timestamp when the order shipped (nullable).",
        "delivered_at": "Timestamp when the order was delivered (nullable).",
        "num_of_item": "Number of items in the order.",
    },
    "order_items": {
        "id": "Order-item identifier (primary key).",
        "order_id": "Parent order (FK -> orders.order_id).",
        "user_id": "Customer who placed the order (FK -> users.id).",
        "product_id": "Product purchased (FK -> products.id).",
        "inventory_item_id": "Specific inventory unit sold (FK -> inventory_items.id).",
        "status": "Line-item status (e.g. Complete, Returned).",
        "sale_price": "Price actually paid for this item.",
    },
    "inventory_items": {
        "id": "Inventory-unit identifier (primary key).",
        "product_id": "Product this unit belongs to (FK -> products.id).",
        "created_at": "Timestamp when the unit entered inventory.",
        "sold_at": "Timestamp when the unit was sold (null if unsold).",
        "cost": "Unit cost.",
        "product_category": "Denormalized product category.",
        "product_name": "Denormalized product name.",
        "product_brand": "Denormalized product brand.",
        "product_retail_price": "Denormalized retail price.",
        "product_department": "Denormalized department.",
        "product_distribution_center_id": "Distribution center holding the unit.",
        "available": "Derived flag: 1 if still available (not sold).",
    },
    "events": {
        "id": "Event identifier (primary key).",
        "user_id": "Customer linked to the event (nullable for anonymous traffic).",
        "sequence_number": "Order of the event within its session.",
        "session_id": "Browsing session identifier.",
        "created_at": "Timestamp of the event.",
        "ip_address": "IP address of the visitor.",
        "city": "City inferred from the visit.",
        "state": "State / prefecture inferred from the visit.",
        "postal_code": "Postal code inferred from the visit.",
        "browser": "Browser used (e.g. Chrome, Safari).",
        "traffic_source": "Channel that brought the visitor.",
        "uri": "Page / endpoint visited.",
        "event_type": "Action type (home, product, cart, purchase, ...).",
        "user_type": "Visitor type (new / returning / registered).",
    },
    "distribution_centers": {
        "id": "Distribution-center identifier (primary key).",
        "name": "Distribution-center name.",
    },
    "customer_activity": {
        "user_id": "Customer identifier (FK -> users.id).",
        "first_order_date": "Date of the customer's first order.",
        "last_order_date": "Date of the customer's most recent order.",
        "days_since_last_order": "Days between the last order and 2022-06-08 (recency).",
    },
}

REPORTS_META = [
    {
        "file": "eda_target_distribution.png",
        "title": "Target Distribution",
        "section": "EDA",
        "caption": "Active vs. Not Active customers used as the churn label (is_active).",
    },
    {
        "file": "eda_feature_distributions.png",
        "title": "Feature Distributions",
        "section": "EDA",
        "caption": "Key behavioural features split by activity status.",
    },
    {
        "file": "eda_correlation_matrix.png",
        "title": "Correlation Matrix",
        "section": "EDA",
        "caption": "Correlation between numerical features and the target.",
    },
    {
        "file": "eda_behavior_vs_activity.png",
        "title": "Behaviour vs. Activity",
        "section": "EDA",
        "caption": "Recency, order count and lifetime differ sharply between active and inactive customers.",
    },
    {
        "file": "model_comparison.png",
        "title": "Model Comparison",
        "section": "Model Evaluation",
        "caption": "Accuracy, F1, ROC-AUC and PR-AUC across the four candidate models.",
    },
    {
        "file": "confusion_matrices.png",
        "title": "Confusion Matrices",
        "section": "Model Evaluation",
        "caption": "Per-model confusion matrices on the held-out test set.",
    },
    {
        "file": "roc_curves.png",
        "title": "ROC Curves",
        "section": "Model Evaluation",
        "caption": "Higher AUC means better ranking of active vs. inactive customers.",
    },
    {
        "file": "pr_curves.png",
        "title": "Precision-Recall Curves",
        "section": "Model Evaluation",
        "caption": "Precision-recall trade-off, informative for the minority class.",
    },
    {
        "file": "feature_importance.png",
        "title": "Feature Importance",
        "section": "Model Evaluation",
        "caption": "Most influential features in the best-performing model.",
    },
    {
        "file": "improved_model_comparison.png",
        "title": "Improved Model Comparison",
        "section": "Improved Model",
        "caption": "Tuned HistGradientBoosting/XGBoost compared with logistic regression and random forest.",
    },
    {
        "file": "improved_roc_curves.png",
        "title": "Improved ROC Curves",
        "section": "Improved Model",
        "caption": "ROC curves for the upgraded feature set (events, returns, trends, ratios).",
    },
    {
        "file": "improved_pr_curves.png",
        "title": "Improved Precision-Recall Curves",
        "section": "Improved Model",
        "caption": "Precision-recall trade-off for the improved models.",
    },
    {
        "file": "improved_confusion_matrix.png",
        "title": "Improved Confusion Matrix",
        "section": "Improved Model",
        "caption": "Best improved model at its tuned decision threshold.",
    },
    {
        "file": "improved_feature_importance.png",
        "title": "Improved Feature Importance",
        "section": "Improved Model",
        "caption": "Permutation importance: which features actually move ROC-AUC.",
    },
    {
        "file": "improved_threshold_curve.png",
        "title": "Threshold Tuning",
        "section": "Improved Model",
        "caption": "Macro-F1 on out-of-fold predictions vs. decision threshold.",
    },
]

FEATURE_LABELS = {
    "age": "Age",
    "total_orders": "Total orders",
    "total_items": "Total items",
    "total_revenue": "Total revenue",
    "total_profit": "Total profit",
    "avg_order_value": "Average order value",
    "recency": "Days since last order",
    "tenure_days": "Tenure (days since first order)",
    "customer_lifetime_days": "Customer lifetime (days)",
    "distinct_categories": "Distinct categories bought",
    "distinct_departments": "Distinct departments bought",
    "return_rate": "Return rate",
    "cancel_rate": "Cancel rate",
    "orders_last_180d": "Orders in last 180d",
    "orders_prev_180d": "Orders in previous 180d",
    "n_events": "Number of events",
    "n_sessions": "Number of sessions",
    "ev_cart": "Cart events",
    "ev_purchase": "Purchase events",
    "event_recency": "Days since last event",
    "avg_discount": "Average discount",
}


def data_available() -> bool:
    return CLEANED.is_dir() and any(CLEANED.glob("*.parquet"))


@st.cache_data(show_spinner=False)
def get_table_inventory() -> pd.DataFrame:
    rows = []
    for name, meta in TABLE_META.items():
        path = CLEANED / f"{name}.parquet"
        if not path.exists():
            continue
        pf = pq.ParquetFile(path)
        rows.append(
            {
                "Table": name,
                "Layer": meta["layer"],
                "Rows": pf.metadata.num_rows,
                "Columns": pf.metadata.num_columns,
                "Description": meta["desc"],
            }
        )
    return pd.DataFrame(rows)


@st.cache_data(show_spinner=False)
def get_sample(name: str, n: int = 8) -> pd.DataFrame:
    pf = pq.ParquetFile(CLEANED / f"{name}.parquet")
    batch = next(pf.iter_batches(batch_size=n))
    return batch.to_pandas()


@st.cache_data(show_spinner=False)
def get_schema(name: str) -> pd.DataFrame:
    pf = pq.ParquetFile(CLEANED / f"{name}.parquet")
    docs = COLUMN_DOCS.get(name, {})
    rows = [
        {
            "Column": field.name,
            "Type": str(field.type),
            "Description": docs.get(field.name, ""),
        }
        for field in pf.schema_arrow
    ]
    return pd.DataFrame(rows)


@st.cache_data(show_spinner=False)
def get_validation(name: str) -> pd.DataFrame:
    path = VALIDATION / name
    if not path.exists():
        return pd.DataFrame()
    df = pd.read_csv(path)
    for col in df.columns:
        if df[col].dtype == object:
            lowered = df[col].astype(str).str.lower()
            if set(lowered.unique()) <= {"true", "false"}:
                df[col] = lowered == "true"
    return df


@st.cache_data(show_spinner="Building improved customer features...")
def build_improved_features() -> pd.DataFrame:
    return build_features(CLEANED)


def _defaults_and_stats(df: pd.DataFrame) -> tuple[dict, dict]:
    defaults, stats = {}, {}
    for col in NUMERIC_FEATURES:
        series = df[col]
        has_values = series.notna().any()
        defaults[col] = float(series.median()) if has_values else 0.0
        stats[col] = {
            "min": float(series.min()) if has_values else 0.0,
            "max": float(series.max()) if has_values else 0.0,
            "median": defaults[col],
        }
    for col in CATEGORICAL_FEATURES:
        mode = df[col].mode()
        defaults[col] = str(mode.iloc[0]) if not mode.empty else "Unknown"
        stats[col] = {"values": sorted(df[col].astype(str).unique().tolist())}
    return defaults, stats


@st.cache_resource(show_spinner="Loading the improved churn model...")
def load_churn_model() -> dict:
    artifact = MODELS / "churn_model.joblib"
    if artifact.exists():
        return joblib.load(artifact)

    df = build_improved_features()
    X, y = df[FEATURES], df[TARGET]
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )
    pipeline = make_histgb()
    pipeline.fit(X_train, y_train)
    proba = pipeline.predict_proba(X_test)[:, 1]
    defaults, stats = _defaults_and_stats(X_train)
    return {
        "pipeline": pipeline,
        "features": FEATURES,
        "numeric_features": NUMERIC_FEATURES,
        "categorical_features": CATEGORICAL_FEATURES,
        "threshold": 0.5,
        "defaults": defaults,
        "stats": stats,
        "metrics": {
            "best_model": "HistGradientBoosting (fallback)",
            "best_threshold": 0.5,
            "n_customers": int(len(df)),
            "active_share": float(y.mean()),
            "models": {
                "HistGradientBoosting": {
                    "test": {
                        "roc_auc": float(roc_auc_score(y_test, proba)),
                        "pr_auc": float(average_precision_score(y_test, proba)),
                    }
                }
            },
            "feature_importance": [],
        },
    }


@st.cache_data(show_spinner=False)
def load_improved_metrics() -> dict | None:
    path = REPORTS / "improved_metrics.json"
    if not path.exists():
        return None
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def predict_active_probability(bundle: dict, inputs: dict) -> float:
    row = pd.DataFrame([inputs])[bundle["features"]]
    return float(bundle["pipeline"].predict_proba(row)[0, 1])

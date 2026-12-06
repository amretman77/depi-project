"""Customer Churn Classification inference service using the saved MLflow Logistic Regression pipeline."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import pickle
import sqlite3
import sys
from typing import Any

import joblib
import pandas as pd
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from depi_project.ml.runner import (  # noqa: E402
    CHURN_FEATURES,
    CHURN_METADATA_PATH,
    CHURN_MODEL_PATH,
    MLFLOW_DB_PATH,
    get_churn_threshold,
)
from streamlit_app.services.database import run_query  # noqa: E402
from streamlit_app.utils.validation import validate_churn_inputs  # noqa: E402

CHURN_RUN_ID = "2bd7d7551cea428a9b4e7201b97be77c"


@dataclass(frozen=True)
class ChurnPredictionResult:
    """Structured inference result for customer churn prediction."""

    predicted_class: int
    predicted_label: str
    churn_probability: float
    active_probability: float
    threshold: float
    input_df: pd.DataFrame


@st.cache_resource(show_spinner=False)
def _load_churn_model_cached(model_path: str, mtime_ns: int):
    path = Path(model_path)
    if path.suffix == ".joblib":
        return joblib.load(path)
    with open(path, "rb") as f:
        return pickle.load(f)


def load_churn_model():
    """Load the persisted Logistic Regression pipeline without retraining."""
    if not CHURN_MODEL_PATH.exists():
        raise FileNotFoundError(
            f"Saved Customer Churn model artifact not found at: {CHURN_MODEL_PATH}"
        )
    return _load_churn_model_cached(
        str(CHURN_MODEL_PATH), CHURN_MODEL_PATH.stat().st_mtime_ns
    )


load_churn_model.clear = _load_churn_model_cached.clear


@st.cache_data(ttl=600, show_spinner=False)
def _get_churn_model_metadata_cached(metadata_mtime_ns: int | None) -> dict[str, Any]:
    """Read evaluation metrics and threshold configuration from exported churn metadata."""
    saved_meta: dict[str, Any] = {}
    if CHURN_METADATA_PATH.exists():
        saved_meta = json.loads(CHURN_METADATA_PATH.read_text(encoding="utf-8"))

    mlflow_metrics: dict[str, float] = {}
    if MLFLOW_DB_PATH.exists():
        conn = sqlite3.connect(MLFLOW_DB_PATH)
        try:
            rows = conn.execute(
                "SELECT key, value FROM metrics WHERE run_uuid = ?",
                (CHURN_RUN_ID,),
            ).fetchall()
            mlflow_metrics = {k: float(v) for k, v in rows}
        finally:
            conn.close()

    threshold = float(saved_meta.get("decision_threshold", get_churn_threshold()))
    dataset_meta = saved_meta.get("dataset", {})
    test_meta = saved_meta.get("test_metrics", {})
    cv_meta = saved_meta.get("cv_metrics", {})

    return {
        "model_name": saved_meta.get("model_name", "Logistic Regression Pipeline"),
        "pipeline_steps": saved_meta.get(
            "pipeline_steps",
            [
                "SimpleImputer(strategy='median', add_indicator=False)",
                "StandardScaler()",
                "LogisticRegression(max_iter=1000, class_weight='balanced', random_state=42)",
            ],
        ),
        "threshold": threshold,
        "threshold_method": saved_meta.get(
            "threshold_method",
            "Youden's J (argmax(TPR - FPR)) on 5-fold OOF validation probabilities",
        ),
        "notebook_threshold_note": (
            f"Loaded from model configuration ({CHURN_METADATA_PATH.name}): "
            f"{threshold:.3f} via {saved_meta.get('threshold_method', 'Youden J on 5-fold OOF')}."
        ),
        "features": list(saved_meta.get("features", CHURN_FEATURES)),
        "artifact_path": str(CHURN_MODEL_PATH.relative_to(PROJECT_ROOT)),
        "metadata_path": str(CHURN_METADATA_PATH.relative_to(PROJECT_ROOT)),
        "mlflow_run_id": CHURN_RUN_ID,
        "mlflow_metrics": mlflow_metrics,
        "cv_metrics": cv_meta,
        "test_metrics": test_meta,
        "coefficients": saved_meta.get("coefficients", {}),
        "intercept": saved_meta.get("intercept"),
        "notebook_eval": {
            "roc_auc": float(test_meta.get("roc_auc", 0.5733)),
            "pr_auc": float(test_meta.get("pr_auc", 0.8178)),
            "balanced_accuracy": float(test_meta.get("balanced_accuracy", 0.5443)),
            "accuracy": float(test_meta.get("accuracy", 0.6010)),
            "precision": float(test_meta.get("precision", 0.8094)),
            "recall": float(test_meta.get("recall", 0.6436)),
            "f1_score": float(test_meta.get("f1_score", 0.7171)),
            "train_customers": int(dataset_meta.get("total_customers", 19696)),
            "base_churn_rate": float(dataset_meta.get("base_churn_rate", 0.7855)),
        },
    }


def get_churn_model_metadata() -> dict[str, Any]:
    """Return churn model metadata, reloading automatically if metadata changes on disk."""
    mtime_ns = CHURN_METADATA_PATH.stat().st_mtime_ns if CHURN_METADATA_PATH.exists() else None
    return _get_churn_model_metadata_cached(mtime_ns)


get_churn_model_metadata.clear = _get_churn_model_metadata_cached.clear


def predict_churn(
    recency: int,
    total_orders: int,
    total_items: int,
    total_spent: float,
    avg_order_value: float | None,
    category_diversity: int,
    avg_purchase_gap: float | None,
    account_age: int,
) -> ChurnPredictionResult:
    """Validate inputs and execute inference using the exact saved pipeline and threshold."""
    validated = validate_churn_inputs(
        recency=recency,
        total_orders=total_orders,
        total_items=total_items,
        total_spent=total_spent,
        avg_order_value=avg_order_value,
        category_diversity=category_diversity,
        avg_purchase_gap=avg_purchase_gap,
        account_age=account_age,
    )
    input_df = pd.DataFrame([validated])[CHURN_FEATURES]
    model = load_churn_model()
    threshold = get_churn_threshold()
    churn_prob = float(model.predict_proba(input_df)[0, 1])
    pred = int(churn_prob >= threshold)
    label = "CHURNED" if pred == 1 else "ACTIVE"
    return ChurnPredictionResult(
        predicted_class=pred,
        predicted_label=label,
        churn_probability=churn_prob,
        active_probability=1.0 - churn_prob,
        threshold=threshold,
        input_df=input_df,
    )


@st.cache_data(ttl=300, show_spinner=False)
def load_sample_customers_for_churn(limit: int = 30) -> pd.DataFrame:
    """Fetch real Gold customer feature vectors (snapshot 2021-06-01) for quick testing."""
    return run_query(
        """
        WITH valid_orders AS (
            SELECT
                fs.order_id,
                du.user_id,
                du.full_name,
                od.full_date AS order_date,
                cd.full_date AS signup_date,
                dp.category,
                fs.sale_price
            FROM gold.fact_sales fs
            JOIN gold.dim_user du ON du.user_key = fs.user_key
            JOIN gold.dim_date od ON od.date_key = fs.order_date_key
            LEFT JOIN gold.dim_date cd ON cd.date_key = du.created_date_key
            LEFT JOIN gold.dim_product dp ON dp.product_key = fs.product_key
            WHERE fs.status IN ('Complete', 'Shipped')
              AND du.user_key <> -1
              AND od.full_date < DATE '2021-06-01'
        ),
        order_dates AS (
            SELECT DISTINCT user_id, order_id, order_date
            FROM valid_orders
        ),
        gaps AS (
            SELECT
                user_id,
                AVG(order_date - prev_date)::float AS avg_purchase_gap
            FROM (
                SELECT
                    user_id,
                    order_date,
                    LAG(order_date) OVER (PARTITION BY user_id ORDER BY order_date, order_id) AS prev_date
                FROM order_dates
            ) t
            WHERE prev_date IS NOT NULL
            GROUP BY user_id
        ),
        agg AS (
            SELECT
                v.user_id,
                MAX(v.full_name) AS full_name,
                (DATE '2021-06-01' - MAX(v.order_date))::int AS "Recency",
                COUNT(DISTINCT v.order_id)::int AS "Total_Orders",
                COUNT(*)::int AS "Total_Items",
                ROUND(SUM(v.sale_price), 2)::float AS "Total_Spent",
                ROUND(SUM(v.sale_price) / NULLIF(COUNT(DISTINCT v.order_id), 0), 2)::float AS "Avg_Order_Value",
                COUNT(DISTINCT v.category)::int AS "Category_Diversity",
                (DATE '2021-06-01' - MIN(v.signup_date))::int AS "Account_Age"
            FROM valid_orders v
            GROUP BY v.user_id
        ),
        diversified AS (
            SELECT
                a.user_id,
                a.full_name,
                a."Recency",
                a."Total_Orders",
                a."Total_Items",
                a."Total_Spent",
                a."Avg_Order_Value",
                a."Category_Diversity",
                ROUND(g.avg_purchase_gap::numeric, 2)::float AS "Avg_Purchase_Gap",
                a."Account_Age",
                ROW_NUMBER() OVER (
                    PARTITION BY LEAST(a."Total_Orders", 4), (a."Recency" > 180)
                    ORDER BY a."Recency" ASC, a.user_id ASC
                ) AS bucket_rn
            FROM agg a
            LEFT JOIN gaps g ON g.user_id = a.user_id
        )
        SELECT
            user_id,
            full_name,
            "Recency",
            "Total_Orders",
            "Total_Items",
            "Total_Spent",
            "Avg_Order_Value",
            "Category_Diversity",
            "Avg_Purchase_Gap",
            "Account_Age"
        FROM diversified
        ORDER BY bucket_rn ASC, "Total_Orders" ASC, "Recency" ASC
        LIMIT :limit
        """,
        {"limit": int(limit)},
    )

"""One-time exporter for the unpersisted profit forecasting models from models/Ecommernce.ipynb.

Reproduces the exact notebook feature engineering and 80/20 chronological
train/test split from ``load_ml_datasets()``, verifies that the revenue models
match the saved MLflow artifacts, and serializes ``lr_profit`` and ``rf_profit``
with joblib so the Streamlit app performs pure inference without retraining.
"""

from __future__ import annotations

import json
from pathlib import Path
import sys

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from depi_project.etl.gold import load_ml_datasets  # noqa: E402
from depi_project.ml.runner import (  # noqa: E402
    FORECAST_FEATURES,
    LR_PROFIT_PATH,
    LR_REVENUE_PATH,
    PROFIT_METADATA_PATH,
    RF_PROFIT_PATH,
    RF_REVENUE_PATH,
    add_forecast_lag_features,
    build_monthly_series,
    load_skops_model,
)


def build_monthly_ml_dataset() -> pd.DataFrame:
    """Reproduce exact monthly dataset construction from models/Ecommernce.ipynb."""
    _, orders, order_items, products = load_ml_datasets()
    monthly_data = build_monthly_series(orders, order_items, products)
    ml_data = (
        monthly_data[
            (monthly_data["Month"] > "2019-01-01") & (monthly_data["Month"] < "2022-06-01")
        ]
        .copy()
        .reset_index(drop=True)
    )
    return add_forecast_lag_features(ml_data).dropna().reset_index(drop=True)


def main() -> None:
    ml_data = build_monthly_ml_dataset()
    X = ml_data[FORECAST_FEATURES]
    y_rev = ml_data["Monthly_Revenue"]
    y_prof = ml_data["Monthly_Profit"]

    split_index = int(len(X) * 0.8)
    X_train, X_test = X.iloc[:split_index], X.iloc[split_index:]
    y_rev_train = y_rev.iloc[:split_index]
    y_prof_train, y_prof_test = y_prof.iloc[:split_index], y_prof.iloc[split_index:]

    # Verify exact parity with persisted MLflow revenue models
    lr_rev_check = LinearRegression().fit(X_train, y_rev_train)
    rf_rev_check = RandomForestRegressor(n_estimators=100, random_state=42).fit(
        X_train, y_rev_train
    )
    saved_lr_rev = load_skops_model(LR_REVENUE_PATH)
    saved_rf_rev = load_skops_model(RF_REVENUE_PATH)

    assert np.allclose(lr_rev_check.predict(X_test), saved_lr_rev.predict(X_test)), (
        "LR revenue parity check failed"
    )
    assert np.allclose(rf_rev_check.predict(X_test), saved_rf_rev.predict(X_test)), (
        "RF revenue parity check failed"
    )

    # Fit exact notebook profit models and export
    lr_profit = LinearRegression().fit(X_train, y_prof_train)
    rf_profit = RandomForestRegressor(n_estimators=100, random_state=42).fit(
        X_train, y_prof_train
    )

    LR_PROFIT_PATH.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(lr_profit, LR_PROFIT_PATH)
    joblib.dump(rf_profit, RF_PROFIT_PATH)

    lr_pred = lr_profit.predict(X_test)
    rf_pred = rf_profit.predict(X_test)
    metrics = {
        "train_rows": int(len(X_train)),
        "test_rows": int(len(X_test)),
        "lr_profit": {
            "MAE": float(mean_absolute_error(y_prof_test, lr_pred)),
            "RMSE": float(np.sqrt(mean_squared_error(y_prof_test, lr_pred))),
            "R2": float(r2_score(y_prof_test, lr_pred)),
        },
        "rf_profit": {
            "MAE": float(mean_absolute_error(y_prof_test, rf_pred)),
            "RMSE": float(np.sqrt(mean_squared_error(y_prof_test, rf_pred))),
            "R2": float(r2_score(y_prof_test, rf_pred)),
        },
    }
    PROFIT_METADATA_PATH.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print("Exported profit models successfully:")
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()

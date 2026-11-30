from __future__ import annotations

import json
import warnings
from pathlib import Path

import joblib
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from sklearn.base import clone
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    ConfusionMatrixDisplay,
    accuracy_score,
    average_precision_score,
    balanced_accuracy_score,
    brier_score_loss,
    confusion_matrix,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
    roc_curve,
)
from sklearn.model_selection import (
    RandomizedSearchCV,
    StratifiedKFold,
    cross_val_predict,
    train_test_split,
)
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from xgboost import XGBClassifier

from depi_project.ml.features import (
    CATEGORICAL_FEATURES,
    FEATURE_CUTOFF,
    FEATURES,
    NUMERIC_FEATURES,
    REFERENCE_DATE,
    TARGET,
    build_features,
)

warnings.filterwarnings("ignore")

ROOT = Path(__file__).resolve().parents[3]
DATA_DIR = ROOT / "cleaned_data"
REPORTS_DIR = ROOT / "reports"
MODELS_DIR = ROOT / "models"

DEFAULT_HISTGB_PARAMS = {
    "max_iter": 500,
    "learning_rate": 0.05,
    "max_depth": 3,
    "min_samples_leaf": 100,
    "l2_regularization": 0.5,
    "max_bins": 128,
}

DEFAULT_XGB_PARAMS = {
    "n_estimators": 400,
    "max_depth": 5,
    "learning_rate": 0.05,
    "subsample": 0.8,
    "colsample_bytree": 0.8,
    "reg_lambda": 2.0,
    "min_child_weight": 5,
}


def make_preprocessor(scale: bool = False) -> ColumnTransformer:
    numeric_steps = [("impute", SimpleImputer(strategy="median"))]
    if scale:
        numeric_steps.append(("scale", StandardScaler()))
    return ColumnTransformer(
        [
            ("cat", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL_FEATURES),
            ("num", Pipeline(numeric_steps), NUMERIC_FEATURES),
        ],
        remainder="drop",
    )


def make_histgb(params: dict | None = None) -> Pipeline:
    merged = {**DEFAULT_HISTGB_PARAMS, **(params or {})}
    return Pipeline(
        [
            ("prep", make_preprocessor()),
            ("model", HistGradientBoostingClassifier(random_state=42, **merged)),
        ]
    )


def make_models(y_train: pd.Series) -> dict[str, Pipeline]:
    pos_weight = float((y_train == 0).sum() / max((y_train == 1).sum(), 1))
    return {
        "Logistic Regression": Pipeline(
            [
                ("prep", make_preprocessor(scale=True)),
                (
                    "model",
                    LogisticRegression(
                        max_iter=3000, class_weight="balanced", random_state=42
                    ),
                ),
            ]
        ),
        "Random Forest": Pipeline(
            [
                ("prep", make_preprocessor()),
                (
                    "model",
                    RandomForestClassifier(
                        n_estimators=400,
                        max_depth=16,
                        min_samples_split=10,
                        class_weight="balanced",
                        random_state=42,
                        n_jobs=-1,
                    ),
                ),
            ]
        ),
        "HistGradientBoosting": make_histgb(),
        "XGBoost": Pipeline(
            [
                ("prep", make_preprocessor()),
                (
                    "model",
                    XGBClassifier(
                        random_state=42,
                        eval_metric="logloss",
                        n_jobs=-1,
                        scale_pos_weight=pos_weight,
                        **DEFAULT_XGB_PARAMS,
                    ),
                ),
            ]
        ),
    }


def tune_model(
    name: str,
    estimator: Pipeline,
    param_distributions: dict,
    X_train: pd.DataFrame,
    y_train: pd.Series,
    n_iter: int,
) -> Pipeline:
    print(f"  tuning {name} ({n_iter} candidates x 3 folds)...")
    search = RandomizedSearchCV(
        estimator,
        param_distributions,
        n_iter=n_iter,
        cv=3,
        scoring="roc_auc",
        random_state=42,
        n_jobs=-1,
        refit=True,
    )
    search.fit(X_train, y_train)
    print(f"    best CV ROC-AUC = {search.best_score_:.4f}")
    return search.best_estimator_


def metrics_at(y_true: pd.Series, proba: np.ndarray, threshold: float) -> dict:
    pred = (proba >= threshold).astype(int)
    cm = confusion_matrix(y_true, pred)
    tn, fp, fn, tp = cm.ravel()
    return {
        "threshold": float(threshold),
        "roc_auc": float(roc_auc_score(y_true, proba)),
        "pr_auc": float(average_precision_score(y_true, proba)),
        "brier": float(brier_score_loss(y_true, proba)),
        "accuracy": float(accuracy_score(y_true, pred)),
        "balanced_accuracy": float(balanced_accuracy_score(y_true, pred)),
        "precision_active": float(precision_score(y_true, pred, zero_division=0)),
        "recall_active": float(recall_score(y_true, pred)),
        "f1_active": float(f1_score(y_true, pred)),
        "precision_not_active": float(
            precision_score(y_true, pred, pos_label=0, zero_division=0)
        ),
        "recall_not_active": float(recall_score(y_true, pred, pos_label=0)),
        "f1_not_active": float(f1_score(y_true, pred, pos_label=0)),
        "macro_f1": float(f1_score(y_true, pred, average="macro")),
        "true_negatives": int(tn),
        "false_positives": int(fp),
        "false_negatives": int(fn),
        "true_positives": int(tp),
    }


def recall_at_fraction(y_true: pd.Series, proba: np.ndarray, fraction: float) -> dict:
    n = max(int(len(y_true) * fraction), 1)
    order = np.argsort(proba)[::-1][:n]
    captured = int(np.asarray(y_true)[order].sum())
    total = int(np.asarray(y_true).sum())
    recall = captured / total if total else 0.0
    return {
        "fraction": fraction,
        "captured_active": captured,
        "recall": float(recall),
        "lift": float(recall / fraction) if fraction else 0.0,
    }


def save_reports(
    results: dict[str, dict],
    best_name: str,
    best_threshold: float,
    threshold_grid: np.ndarray,
    threshold_scores: np.ndarray,
    importance: pd.DataFrame,
    y_test: pd.Series,
) -> None:
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    colors = ["#3498db", "#e74c3c", "#2ecc71", "#f39c12"]

    comparison = pd.DataFrame(
        {
            name: {
                "ROC-AUC": res["test"]["roc_auc"],
                "PR-AUC": res["test"]["pr_auc"],
                "Balanced Acc": res["test"]["balanced_accuracy"],
                "Macro-F1": res["test"]["macro_f1"],
            }
            for name, res in results.items()
        }
    ).T
    ax = comparison.plot(kind="bar", figsize=(12, 6), rot=0, width=0.78, color=colors)
    ax.set_ylim(0, 1.0)
    ax.set_ylabel("Score")
    ax.set_title("Improved Model Comparison (test set)")
    ax.legend(bbox_to_anchor=(1.02, 1), loc="upper left")
    for container in ax.containers:
        ax.bar_label(container, fmt="%.3f", fontsize=7, padding=2)
    plt.tight_layout()
    plt.savefig(REPORTS_DIR / "improved_model_comparison.png", dpi=150)
    plt.close()

    plt.figure(figsize=(9, 7))
    for (name, res), color in zip(results.items(), colors):
        fpr, tpr, _ = roc_curve(y_test, res["test_proba"])
        plt.plot(
            fpr,
            tpr,
            color=color,
            linewidth=2,
            label=f"{name} (AUC = {res['test']['roc_auc']:.4f})",
        )
    plt.plot([0, 1], [0, 1], "k--", alpha=0.4)
    plt.xlabel("False Positive Rate")
    plt.ylabel("True Positive Rate")
    plt.title("Improved Model ROC Curves")
    plt.legend(loc="lower right")
    plt.grid(alpha=0.3)
    plt.tight_layout()
    plt.savefig(REPORTS_DIR / "improved_roc_curves.png", dpi=150)
    plt.close()

    plt.figure(figsize=(9, 7))
    for (name, res), color in zip(results.items(), colors):
        precision, recall, _ = precision_recall_curve(y_test, res["test_proba"])
        plt.plot(
            recall,
            precision,
            color=color,
            linewidth=2,
            label=f"{name} (PR-AUC = {res['test']['pr_auc']:.4f})",
        )
    plt.axhline(y_test.mean(), color="k", linestyle="--", alpha=0.4)
    plt.xlabel("Recall")
    plt.ylabel("Precision")
    plt.title("Improved Model Precision-Recall Curves")
    plt.legend(loc="upper right")
    plt.grid(alpha=0.3)
    plt.tight_layout()
    plt.savefig(REPORTS_DIR / "improved_pr_curves.png", dpi=150)
    plt.close()

    best_test = results[best_name]["test"]
    cm = confusion_matrix(
        y_test, (results[best_name]["test_proba"] >= best_threshold).astype(int)
    )
    disp = ConfusionMatrixDisplay(
        cm, display_labels=["Not Active (0)", "Active (1)"]
    )
    fig, ax = plt.subplots(figsize=(6, 5))
    disp.plot(ax=ax, cmap="Blues", values_format="d")
    ax.set_title(
        f"Confusion Matrix - {best_name}\n"
        f"threshold = {best_threshold:.2f}, macro-F1 = {best_test['macro_f1']:.3f}"
    )
    plt.tight_layout()
    plt.savefig(REPORTS_DIR / "improved_confusion_matrix.png", dpi=150)
    plt.close()

    top = importance.head(20).iloc[::-1]
    plt.figure(figsize=(10, 8))
    plt.barh(top["Feature"], top["Importance"], color="#3498db")
    plt.xlabel("Permutation importance (drop in ROC-AUC)")
    plt.title(f"Improved Feature Importance - {best_name}")
    plt.tight_layout()
    plt.savefig(REPORTS_DIR / "improved_feature_importance.png", dpi=150)
    plt.close()

    plt.figure(figsize=(9, 5))
    plt.plot(threshold_grid, threshold_scores, color="#2ecc71", linewidth=2)
    plt.axvline(
        best_threshold,
        color="#e74c3c",
        linestyle="--",
        label=f"chosen threshold = {best_threshold:.2f}",
    )
    plt.xlabel("Decision threshold")
    plt.ylabel("Macro-F1 (out-of-fold)")
    plt.title("Threshold Tuning on Out-of-Fold Training Predictions")
    plt.legend()
    plt.grid(alpha=0.3)
    plt.tight_layout()
    plt.savefig(REPORTS_DIR / "improved_threshold_curve.png", dpi=150)
    plt.close()


def _json_safe(value):
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        return None if np.isnan(value) else float(value)
    if isinstance(value, float) and np.isnan(value):
        return None
    return value


def main() -> None:
    print(f"Building features from {DATA_DIR} ...")
    df = build_features(DATA_DIR)
    print(
        f"  {len(df):,} customers | {len(FEATURES)} features | "
        f"active share = {df[TARGET].mean():.2%}"
    )

    X = df[FEATURES]
    y = df[TARGET]
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )
    print(f"  train = {len(X_train):,} | test = {len(X_test):,}")

    models = make_models(y_train)

    print("Tuning gradient boosting models...")
    models["HistGradientBoosting"] = tune_model(
        "HistGradientBoosting",
        models["HistGradientBoosting"],
        {
            "model__max_iter": [200, 300, 500],
            "model__learning_rate": [0.02, 0.03, 0.05, 0.08],
            "model__max_depth": [3, 4, 6, 8, None],
            "model__min_samples_leaf": [20, 50, 100],
            "model__l2_regularization": [0.0, 0.5, 1.0, 2.0],
            "model__max_bins": [128, 255],
        },
        X_train,
        y_train,
        n_iter=12,
    )
    models["XGBoost"] = tune_model(
        "XGBoost",
        models["XGBoost"],
        {
            "model__n_estimators": [200, 300, 500],
            "model__max_depth": [3, 4, 5, 6],
            "model__learning_rate": [0.02, 0.03, 0.05, 0.08],
            "model__subsample": [0.7, 0.8, 1.0],
            "model__colsample_bytree": [0.6, 0.8, 1.0],
            "model__reg_lambda": [1.0, 2.0, 5.0],
            "model__min_child_weight": [1, 5, 10],
        },
        X_train,
        y_train,
        n_iter=10,
    )

    print("Fitting models and collecting out-of-fold predictions...")
    skf = StratifiedKFold(n_splits=5, shuffle=True, random_state=42)
    results: dict[str, dict] = {}
    for name, estimator in models.items():
        estimator.fit(X_train, y_train)
        oof_proba = cross_val_predict(
            clone(estimator), X_train, y_train, cv=skf, method="predict_proba", n_jobs=-1
        )[:, 1]
        test_proba = estimator.predict_proba(X_test)[:, 1]
        results[name] = {
            "estimator": estimator,
            "oof_proba": oof_proba,
            "test_proba": test_proba,
            "oof_auc": float(roc_auc_score(y_train, oof_proba)),
            "oof_pr_auc": float(average_precision_score(y_train, oof_proba)),
        }
        print(f"  {name:24s} OOF AUC = {results[name]['oof_auc']:.4f}")

    best_name = max(results, key=lambda n: results[n]["oof_auc"])
    print(f"Best model by OOF ROC-AUC: {best_name}")

    threshold_grid = np.linspace(0.05, 0.95, 181)
    for name, res in results.items():
        scores = np.array(
            [
                f1_score(
                    y_train, (res["oof_proba"] >= t).astype(int), average="macro"
                )
                for t in threshold_grid
            ]
        )
        res["threshold"] = float(threshold_grid[int(np.argmax(scores))])
        res["threshold_scores"] = scores
        res["test"] = metrics_at(y_test, res["test_proba"], res["threshold"])
        res["test_default"] = metrics_at(y_test, res["test_proba"], 0.5)
        res["recall_at_10pct"] = recall_at_fraction(y_test, res["test_proba"], 0.10)
        res["recall_at_20pct"] = recall_at_fraction(y_test, res["test_proba"], 0.20)

    best_threshold = results[best_name]["threshold"]
    threshold_scores = results[best_name]["threshold_scores"]
    print(f"  tuned threshold (best model) = {best_threshold:.2f}")

    best_estimator = results[best_name]["estimator"]

    print("Computing permutation importance...")
    from sklearn.inspection import permutation_importance

    perm = permutation_importance(
        best_estimator,
        X_test,
        y_test,
        scoring="roc_auc",
        n_repeats=3,
        random_state=42,
        n_jobs=-1,
    )
    importance = (
        pd.DataFrame({"Feature": FEATURES, "Importance": perm.importances_mean})
        .sort_values("Importance", ascending=False)
        .reset_index(drop=True)
    )

    save_reports(
        results,
        best_name,
        best_threshold,
        threshold_grid,
        threshold_scores,
        importance,
        y_test,
    )

    defaults = {}
    stats = {}
    for col in NUMERIC_FEATURES:
        series = X_train[col]
        defaults[col] = float(series.median()) if series.notna().any() else 0.0
        stats[col] = {
            "min": float(series.min()) if series.notna().any() else 0.0,
            "max": float(series.max()) if series.notna().any() else 0.0,
            "median": defaults[col],
        }
    for col in CATEGORICAL_FEATURES:
        mode = X_train[col].mode()
        defaults[col] = str(mode.iloc[0]) if not mode.empty else "Unknown"
        stats[col] = {"values": sorted(X_train[col].astype(str).unique().tolist())}

    summary = {
        "reference_date": REFERENCE_DATE.date().isoformat(),
        "feature_cutoff": FEATURE_CUTOFF.date().isoformat(),
        "n_customers": int(len(df)),
        "n_features": len(FEATURES),
        "active_share": float(y.mean()),
        "n_train": int(len(X_train)),
        "n_test": int(len(X_test)),
        "best_model": best_name,
        "best_threshold": best_threshold,
        "models": {
            name: {
                "threshold": res["threshold"],
                "oof_roc_auc": res["oof_auc"],
                "oof_pr_auc": res["oof_pr_auc"],
                "test": res["test"],
                "test_default_threshold": res["test_default"],
                "recall_at_10pct": res["recall_at_10pct"],
                "recall_at_20pct": res["recall_at_20pct"],
            }
            for name, res in results.items()
        },
        "feature_importance": importance.head(20).to_dict(orient="records"),
    }

    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    joblib.dump(
        {
            "pipeline": best_estimator,
            "features": FEATURES,
            "numeric_features": NUMERIC_FEATURES,
            "categorical_features": CATEGORICAL_FEATURES,
            "threshold": best_threshold,
            "defaults": defaults,
            "stats": stats,
            "metrics": summary,
        },
        MODELS_DIR / "churn_model.joblib",
    )
    with open(REPORTS_DIR / "improved_metrics.json", "w", encoding="utf-8") as fh:
        json.dump(_json_safe(summary), fh, indent=2)

    best = results[best_name]["test"]
    print("\n" + "=" * 64)
    print("IMPROVED CHURN MODEL SUMMARY")
    print("=" * 64)
    print(f"Best model      : {best_name}")
    print(f"Threshold       : {best_threshold:.2f}")
    print(f"Test ROC-AUC    : {best['roc_auc']:.4f}")
    print(f"Test PR-AUC     : {best['pr_auc']:.4f}")
    print(f"Balanced acc    : {best['balanced_accuracy']:.4f}")
    print(f"Macro-F1        : {best['macro_f1']:.4f}")
    print(
        f"Recall@10%      : {results[best_name]['recall_at_10pct']['recall']:.4f} "
        f"(lift {results[best_name]['recall_at_10pct']['lift']:.2f}x)"
    )
    print(f"\nArtifacts saved to {MODELS_DIR} and {REPORTS_DIR}")


if __name__ == "__main__":
    main()

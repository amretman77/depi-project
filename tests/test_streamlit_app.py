"""Validation, ML parity, SQL service, and Streamlit page smoke tests for Project Genesis."""

from __future__ import annotations

import math
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pytest
from streamlit.testing.v1 import AppTest

from streamlit_app.services.airflow_service import (
    check_airflow_api_status,
    get_dbt_run_metadata,
    get_parquet_staging_inventory,
    get_warehouse_inventory_and_freshness,
    parse_airflow_local_logs,
)
from streamlit_app.services.churn_service import (
    CHURN_FEATURES,
    get_churn_model_metadata,
    load_churn_model,
    predict_churn,
)
from streamlit_app.services.data_service import (
    get_bi_filter_options,
    get_bi_summary_and_monthly,
    get_executive_kpis,
    get_gold_columns,
    list_gold_objects,
    query_gold_explorer,
)
from streamlit_app.services.database import check_db_health
from streamlit_app.services.forecasting_service import (
    FORECAST_FEATURES,
    get_forecast_backtest_and_history,
    load_forecast_models,
    predict_forecast,
)
from streamlit_app.services.segmentation_service import (
    assign_customer_cluster,
    compute_segmentation_overview,
    load_segmentation_pipeline,
)
from streamlit_app.utils.validation import (
    validate_churn_inputs,
    validate_forecast_inputs,
    validate_rfm_inputs,
)

PAGES_DIR = Path(__file__).resolve().parents[1] / "streamlit_app" / "pages"


class TestValidation:
    def test_churn_validation_auto_aov_and_nan_gap(self):
        out = validate_churn_inputs(
            recency=10,
            total_orders=4,
            total_items=6,
            total_spent=200.0,
            avg_order_value=None,
            category_diversity=3,
            avg_purchase_gap=None,
            account_age=180,
        )
        assert out["Avg_Order_Value"] == pytest.approx(50.0)
        assert math.isnan(out["Avg_Purchase_Gap"])

    def test_churn_validation_rejects_zero_orders(self):
        with pytest.raises(ValueError, match="Total_Orders"):
            validate_churn_inputs(10, 0, 1, 50.0, None, 1, None, 10)

    def test_forecast_validation_auto_rolling_means_and_quarter(self):
        out = validate_forecast_inputs(
            revenue_lags=(300.0, 200.0, 100.0),
            profit_lags=(150.0, 100.0, 50.0),
            orders_lags=(30.0, 20.0, 10.0),
            units_lags=(45.0, 30.0, 15.0),
            month_number=5,
        )
        assert out["Monthly_Revenue_Rolling_Mean_3"] == pytest.approx(200.0)
        assert out["Monthly_Profit_Rolling_Mean_3"] == pytest.approx(100.0)
        assert out["Monthly_Orders_Rolling_Mean_3"] == pytest.approx(20.0)
        assert out["Monthly_Units_Sold_Rolling_Mean_3"] == pytest.approx(30.0)
        assert out["Quarter"] == 2

    def test_forecast_validation_rejects_invalid_month(self):
        with pytest.raises(ValueError, match="Month_Number"):
            validate_forecast_inputs(
                (1.0, 1.0, 1.0),
                (1.0, 1.0, 1.0),
                (1.0, 1.0, 1.0),
                (1.0, 1.0, 1.0),
                month_number=13,
            )

    def test_rfm_validation_rejects_zero_frequency(self):
        with pytest.raises(ValueError, match="Frequency"):
            validate_rfm_inputs(recency=10, frequency=0, monetary=50.0)


class TestMLInferenceAndParity:
    def test_churn_model_loads_and_preserves_threshold_and_features(self):
        model = load_churn_model()
        meta = get_churn_model_metadata()
        expected_threshold = float(meta["threshold"])
        assert list(model.feature_names_in_) == CHURN_FEATURES
        assert 0.0 < expected_threshold < 1.0

        res = predict_churn(
            recency=45,
            total_orders=1,
            total_items=1,
            total_spent=59.99,
            avg_order_value=None,
            category_diversity=1,
            avg_purchase_gap=None,
            account_age=120,
        )
        assert res.threshold == pytest.approx(expected_threshold)
        assert 0.0 <= res.churn_probability <= 1.0
        assert res.churn_probability + res.active_probability == pytest.approx(1.0)
        assert res.predicted_class == (1 if res.churn_probability >= expected_threshold else 0)

        # Frequent recent customer should have lower churn risk than an old inactive customer
        recent_freq = predict_churn(
            recency=10,
            total_orders=4,
            total_items=8,
            total_spent=480.0,
            avg_order_value=None,
            category_diversity=4,
            avg_purchase_gap=60.0,
            account_age=300,
        )
        old_lapsed = predict_churn(
            recency=500,
            total_orders=1,
            total_items=1,
            total_spent=45.0,
            avg_order_value=None,
            category_diversity=1,
            avg_purchase_gap=None,
            account_age=700,
        )
        assert recent_freq.churn_probability < old_lapsed.churn_probability
        assert recent_freq.predicted_label == "ACTIVE"
        assert old_lapsed.predicted_label == "CHURNED"

    def test_churn_prediction_service_input_fidelity_and_consistency(self):
        model = load_churn_model()
        base = dict(
            recency=120,
            total_orders=2,
            total_items=3,
            total_spent=185.5,
            avg_order_value=None,
            category_diversity=2,
            avg_purchase_gap=45.0,
            account_age=360,
        )
        res_a = predict_churn(**base)
        res_b = predict_churn(**base)
        assert list(res_a.input_df.columns) == CHURN_FEATURES
        assert res_a.churn_probability == pytest.approx(res_b.churn_probability)
        assert res_a.predicted_class == res_b.predicted_class
        assert res_a.churn_probability + res_a.active_probability == pytest.approx(1.0)

        # Manual Avg_Order_Value override changes only Avg_Order_Value
        res_aov = predict_churn(**{**base, "avg_order_value": 250.0})
        assert res_aov.input_df.loc[0, "Total_Spent"] == pytest.approx(185.5)
        assert res_aov.input_df.loc[0, "Avg_Order_Value"] == pytest.approx(250.0)
        assert res_aov.churn_probability != pytest.approx(res_a.churn_probability)

        # Missing Avg_Purchase_Gap passes NaN to the pipeline's SimpleImputer
        res_nan = predict_churn(**{**base, "avg_purchase_gap": None})
        assert math.isnan(res_nan.input_df.loc[0, "Avg_Purchase_Gap"])
        imputer_median = float(model.named_steps["simpleimputer"].statistics_[CHURN_FEATURES.index("Avg_Purchase_Gap")])
        res_med = predict_churn(**{**base, "avg_purchase_gap": imputer_median})
        assert res_nan.churn_probability == pytest.approx(res_med.churn_probability)

        # Single-feature changes reach the model and follow the configured threshold
        for overrides in (
            {"recency": 5},
            {"recency": 300},
            {"total_orders": 30},
            {"total_spent": 5000.0},
            {"account_age": 30},
            {"account_age": 900},
        ):
            r = predict_churn(**{**base, **overrides})
            assert 0.0 <= r.churn_probability <= 1.0
            assert r.churn_probability + r.active_probability == pytest.approx(1.0)
            assert r.predicted_class == (1 if r.churn_probability >= r.threshold else 0)
            assert r.churn_probability != pytest.approx(res_a.churn_probability)

    @pytest.mark.integration
    def test_forecast_models_match_notebook_backtest(self):
        models = load_forecast_models()
        for key in ("lr_revenue", "rf_revenue", "lr_profit", "rf_profit"):
            assert list(models[key].feature_names_in_) == FORECAST_FEATURES

        eval_df, meta = get_forecast_backtest_and_history()
        assert meta["total_months"] == 37
        assert meta["train_months"] == 29
        assert meta["test_months"] == 8

        # Exact Cell 12 notebook outputs for Linear Regression & Random Forest Revenue
        expected_lr_rev = [
            246284.05, 269983.57, 285828.11, 315733.13,
            361493.58, 381016.29, 406760.39, 483311.42,
        ]
        expected_rf_rev = [
            213786.37, 213786.37, 213786.37, 207556.35,
            207556.35, 207556.35, 207831.78, 208273.77,
        ]
        assert np.allclose(np.round(eval_df["LR_Revenue_Pred"].values, 2), expected_lr_rev)
        assert np.allclose(np.round(eval_df["RF_Revenue_Pred"].values, 2), expected_rf_rev)

        # Single-row manual forecast matches first backtest row
        r0 = eval_df.iloc[0]
        single = predict_forecast(
            revenue_lags=(r0["Monthly_Revenue_Lag_1"], r0["Monthly_Revenue_Lag_2"], r0["Monthly_Revenue_Lag_3"]),
            profit_lags=(r0["Monthly_Profit_Lag_1"], r0["Monthly_Profit_Lag_2"], r0["Monthly_Profit_Lag_3"]),
            orders_lags=(r0["Monthly_Orders_Lag_1"], r0["Monthly_Orders_Lag_2"], r0["Monthly_Orders_Lag_3"]),
            units_lags=(r0["Monthly_Units_Sold_Lag_1"], r0["Monthly_Units_Sold_Lag_2"], r0["Monthly_Units_Sold_Lag_3"]),
            month_number=int(r0["Month_Number"]),
        )
        assert single.lr_revenue == pytest.approx(float(r0["LR_Revenue_Pred"]))
        assert single.rf_revenue == pytest.approx(float(r0["RF_Revenue_Pred"]))
        assert single.lr_profit == pytest.approx(float(r0["LR_Profit_Pred"]))
        assert single.rf_profit == pytest.approx(float(r0["RF_Profit_Pred"]))

    @pytest.mark.integration
    def test_segmentation_pipeline_matches_mlflow_metrics_and_assigns(self):
        pipe = load_segmentation_pipeline()
        assert pipe.named_steps["kmeans"].n_clusters == 4

        overview = compute_segmentation_overview()
        assert overview["total_customers"] == 27337
        assert overview["silhouette_score"] == pytest.approx(0.3908950347963179, rel=1e-4)
        assert len(overview["summary"]) == 4

        res = assign_customer_cluster(recency=25, frequency=2, monetary=220.0)
        assert 0 <= res.cluster_id < 4
        assert math.isfinite(res.pca_1) and math.isfinite(res.pca_2)


@pytest.mark.integration
class TestDatabaseAndObservabilityServices:
    def test_postgres_health_and_kpis(self):
        health = check_db_health()
        assert health["connected"] is True
        assert health["database"] == "depi_db"

        kpis = get_executive_kpis()
        assert kpis["total_orders"] == 124923
        assert kpis["total_customers"] == 100000
        assert kpis["total_products"] == 29120
        assert kpis["total_revenue"] > 10_000_000

    def test_data_explorer_discovery_pagination_and_guard(self):
        objs = list_gold_objects()
        assert len(objs) == 19
        assert "vw_orders" in objs["object_name"].values
        assert "fact_stream_events_hourly" not in objs["object_name"].values

        cols = get_gold_columns("vw_orders")
        assert "order_id" in cols["column_name"].values

        df_p1, total = query_gold_explorer(
            table_name="fact_events",
            selected_columns=["event_id", "session_id", "sequence_number"],
            sort_column="event_id",
            sort_direction="ASC",
            page=1,
            page_size=25,
        )
        assert len(df_p1) == 25
        assert total > 2_000_000

        with pytest.raises(ValueError, match="Unknown gold object"):
            get_gold_columns("nonexistent; DROP TABLE gold.fact_sales")

    def test_bi_filtered_query(self):
        opts = get_bi_filter_options()
        totals, monthly = get_bi_summary_and_monthly(
            start_date=opts["min_date"],
            end_date=opts["max_date"],
            departments=("Women",),
            categories=(),
            brands=(),
            statuses=("Complete",),
        )
        assert totals["total_orders"] > 0
        assert not monthly.empty

    def test_observability_services(self):
        api_status = check_airflow_api_status()
        assert "api_available" in api_status

        runs_df, tasks_df = parse_airflow_local_logs()
        assert not runs_df.empty
        assert not tasks_df.empty

        dbt_meta = get_dbt_run_metadata()
        assert dbt_meta["available"] is True
        assert len(dbt_meta["results"]) == 10

        pq_df = get_parquet_staging_inventory()
        assert len(pq_df) >= 7

        inv = get_warehouse_inventory_and_freshness()
        assert inv["health"]["connected"] is True
        assert set(["bronze", "silver", "gold", "stream"]).issubset(set(inv["schemas"]))


class TestStreamlitPagesRender:
    def test_entrypoint_app_renders_without_exception(self):
        app_path = PAGES_DIR.parent / "app.py"
        at = AppTest.from_file(str(app_path), default_timeout=20)
        at.run()
        assert not at.exception, f"app.py raised exceptions: {at.exception}"

    def test_dataforge_logo_integration_and_paths(self):
        project_root = PAGES_DIR.parents[1]
        assets_dir = project_root / "assets"
        assert (assets_dir / "logo_icon.png").exists()
        assert (assets_dir / "logo_monochrome_white.png").exists()

        # Entry point configures favicon + sidebar logo without crashing
        at_app = AppTest.from_file(str(PAGES_DIR.parent / "app.py"), default_timeout=20)
        at_app.run()
        assert not at_app.exception

        # Main dashboard header displays DataForge logo
        at_cc = AppTest.from_file(str(PAGES_DIR / "01_Command_Center.py"), default_timeout=20)
        at_cc.run()
        assert not at_cc.exception
        cc_markdown = "\n".join(md.value for md in at_cc.markdown)
        assert "DataForge logo" in cc_markdown
        assert "data:image/png;base64," in cc_markdown

        # Secondary pages do not duplicate the header logo
        at_de = AppTest.from_file(str(PAGES_DIR / "02_Data_Explorer.py"), default_timeout=20)
        at_de.run()
        assert not at_de.exception
        assert "DataForge logo" not in "\n".join(md.value for md in at_de.markdown)

    def test_profitability_page_renders_with_empty_optional_breakdowns(self):
        from datetime import date

        import pandas as pd

        opts = {
            "min_date": date(2024, 1, 1),
            "max_date": date(2024, 1, 31),
            "departments": [], "categories": [], "top_brands": [], "statuses": [],
        }
        totals = {
            "total_orders": 1, "total_units": 1, "unique_customers": 1,
            "total_revenue": 100.0, "total_profit": 25.0, "margin_pct": 25.0,
            "avg_order_value": 100.0, "return_rate_pct": 0.0,
        }
        monthly = pd.DataFrame([{
            "period_label": "2024-01", "orders": 1, "units_sold": 1,
            "revenue": 100.0, "profit": 25.0, "margin_pct": 25.0,
            "avg_order_value": 100.0,
        }])
        empty = pd.DataFrame()
        with (
            patch("streamlit_app.services.data_service.get_bi_filter_options", return_value=opts),
            patch("streamlit_app.services.data_service.get_bi_summary_and_monthly", return_value=(totals, monthly)),
            patch("streamlit_app.services.data_service.get_bi_product_and_brand", return_value=(empty, empty, empty)),
            patch("streamlit_app.services.data_service.get_bi_customer_and_geo", return_value=(empty, empty, empty)),
            patch("streamlit_app.services.data_service.get_customer_segments_summary", return_value=empty),
            patch("streamlit_app.services.data_service.get_bi_orders_and_inventory", return_value=(empty, empty, empty)),
        ):
            at = AppTest.from_file(str(PAGES_DIR / "03_Business_Intelligence.py"), default_timeout=20)
            at.run()

        assert not at.exception
        assert len(at.tabs) == 4
        assert "Interactive Analytics Studio" in "\n".join(item.value for item in at.markdown)

    def test_data_quality_page_renders_from_schema_metadata(self):
        import pandas as pd

        catalog = {
            "objects": pd.DataFrame([
                {"schema_name": "silver", "object_name": "orders", "object_type": "Table", "estimated_rows": 12, "total_bytes": 4096},
                {"schema_name": "gold", "object_name": "fact_sales", "object_type": "Table", "estimated_rows": 8, "total_bytes": 4096},
            ]),
            "columns": pd.DataFrame(columns=["schema_name", "object_name", "column_name", "data_type", "is_nullable"]),
            "constraints": pd.DataFrame(columns=["schema_name", "object_name", "constraint_name", "constraint_type", "validated", "columns", "ref_schema", "ref_table", "ref_columns"]),
        }
        with patch("streamlit_app.services.monitoring_service.get_layer_catalog", return_value=catalog):
            at = AppTest.from_file(str(PAGES_DIR / "09_Data_Quality_Monitor.py"), default_timeout=20)
            at.run()

        assert not at.exception
        assert "Data Quality Monitor" in "\n".join(item.value for item in at.markdown)
        assert len(at.selectbox) == 2

    def test_lineage_page_renders_repository_metadata_without_database(self):
        at = AppTest.from_file(str(PAGES_DIR / "05_Pipeline_Architecture.py"), default_timeout=20)
        at.run()
        assert not at.exception
        assert "Data Lineage" in "\n".join(item.value for item in at.markdown)

    @pytest.mark.parametrize(
        "page_file",
        [
            "01_Command_Center.py",
            "02_Data_Explorer.py",
            "03_Business_Intelligence.py",
            "04_Machine_Learning_Lab.py",
            "05_Pipeline_Architecture.py",
            "06_Pipeline_Monitoring.py",
            "07_Inventory_Intelligence.py",
            "08_Real_Time_Activity.py",
            "09_Data_Quality_Monitor.py",
            "12_ML_Model_Performance.py",
        ],
    )
    def test_page_renders_without_exception(self, page_file: str):
        at = AppTest.from_file(str(PAGES_DIR / page_file), default_timeout=20)
        at.run()
        assert not at.exception, f"{page_file} raised exceptions: {at.exception}"

    def test_inventory_page_kpis_and_error_handling(self):
        from streamlit_app.services.database import DatabaseQueryError

        with patch(
            "streamlit_app.services.inventory_service.get_inventory_filter_options",
            side_effect=DatabaseQueryError("simulated outage"),
        ):
            at = AppTest.from_file(
                str(PAGES_DIR / "07_Inventory_Intelligence.py"), default_timeout=20
            )
            at.run()
        assert not at.exception
        assert any("simulated outage" in item.value for item in at.error)

    def test_realtime_page_controls_and_error_handling(self):
        from streamlit_app.services.database import DatabaseQueryError

        with patch(
            "streamlit_app.services.simulator_service.get_simulator_dashboard_snapshot",
            side_effect=DatabaseQueryError("db unreachable"),
        ):
            at = AppTest.from_file(str(PAGES_DIR / "08_Real_Time_Activity.py"), default_timeout=20)
            at.run()
        assert not at.exception
        assert any("db unreachable" in item.value for item in at.error)

    def test_churn_dashboard_workflow_updates_inputs_overrides_and_presets(self):
        at = AppTest.from_file(str(PAGES_DIR / "04_Machine_Learning_Lab.py"), default_timeout=20)
        at.run()
        assert not at.exception

        # 1. Change inputs and click Run Churn Prediction -> displayed vector & probability match predict_churn
        at.number_input(key="churn_recency").set_value(300)
        at.number_input(key="churn_account_age").set_value(900)
        at.button[0].click().run()
        assert not at.exception

        displayed_df = at.dataframe[0].value
        assert displayed_df.loc[0, "Recency"] == 300
        assert displayed_df.loc[0, "Account_Age"] == 900
        expected = predict_churn(
            recency=300,
            total_orders=2,
            total_items=3,
            total_spent=185.5,
            avg_order_value=None,
            category_diversity=2,
            avg_purchase_gap=45.0,
            account_age=900,
        )
        verdict_md = "\n".join(md.value for md in at.markdown)
        assert expected.predicted_label in verdict_md
        assert f"{expected.churn_probability:.2%}" in verdict_md

        # 2. Manual AOV override persists even when Total_Spent changes simultaneously
        at.checkbox(key="churn_override_aov").check().run()
        assert not at.number_input(key="churn_manual_aov").disabled
        at.number_input(key="churn_manual_aov").set_value(250.0)
        at.number_input(key="churn_total_spent").set_value(500.0)
        at.button[0].click().run()
        assert at.checkbox(key="churn_override_aov").value is True
        assert at.dataframe[0].value.loc[0, "Total_Spent"] == pytest.approx(500.0)
        assert at.dataframe[0].value.loc[0, "Avg_Order_Value"] == pytest.approx(250.0)

        # 3. Disabling override restores auto-calculated AOV = Total_Spent / Total_Orders
        at.checkbox(key="churn_override_aov").uncheck().run()
        at.number_input(key="churn_total_orders").set_value(4)
        at.button[0].click().run()
        assert at.dataframe[0].value.loc[0, "Avg_Order_Value"] == pytest.approx(125.0)
        assert at.number_input(key="churn_manual_aov").value == pytest.approx(125.0)

        # 4. Switching Gold sample presets replaces manual edits without stale widget values
        if any(getattr(sb, "key", None) == "churn_sample_select" for sb in at.selectbox):
            sample_opts = at.selectbox(key="churn_sample_select").options
            if len(sample_opts) > 2:
                at.selectbox(key="churn_sample_select").select(sample_opts[1]).run()
                at.number_input(key="churn_total_orders").set_value(5)
                at.button[0].click().run()
                assert at.dataframe[0].value.loc[0, "Total_Orders"] == 5

                at.selectbox(key="churn_sample_select").select(sample_opts[2]).run()
                assert at.dataframe[0].value.loc[0, "Total_Orders"] == 1

                at.checkbox(key="churn_missing_gap").uncheck().run()
                assert not at.number_input(key="churn_avg_purchase_gap").disabled
                at.number_input(key="churn_avg_purchase_gap").set_value(75.0)
                at.button[0].click().run()
                assert at.dataframe[0].value.loc[0, "Avg_Purchase_Gap"] == pytest.approx(75.0)

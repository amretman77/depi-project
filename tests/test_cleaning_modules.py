"""Smoke and behaviour tests for the refactored cleaning modules.

The modules were extracted from notebooks and previously had no tests at all.
These tests feed small synthetic frames through each pipeline and assert the
documented transformations and Parquet outputs.
"""

import pandas as pd
import pytest

from depi_project.cleaning import (
    distribution_centers,
    events,
    inventory_items,
    order_items,
    orders,
    products,
    user_info,
    users,
)


def _patch_loader(monkeypatch, module, df):
    """Patch a module's ``load_table`` and return the recorded calls."""

    calls = []

    def fake_load_table(schema, table):
        calls.append((schema, table))
        return df.copy()

    monkeypatch.setattr(module, "load_table", fake_load_table)
    return calls


def _output(tmp_path, name):
    return pd.read_parquet(tmp_path / name)


class TestDistributionCenters:
    def test_run_cleans_and_exports(self, tmp_path, monkeypatch):
        df = pd.DataFrame(
            {
                "id": [1, 2],
                "name": ["Memphis TN", "Chicago IL"],
                "latitude": [35.1, 41.8],
                "longitude": [-90.0, -87.6],
                "_ingested_at": [pd.Timestamp("2022-01-01")] * 2,
            }
        )
        monkeypatch.setattr(distribution_centers, "CLEANED_DATA_DIR", tmp_path)
        calls = _patch_loader(monkeypatch, distribution_centers, df)

        distribution_centers.run()

        result = _output(tmp_path, "distribution_centers.parquet")
        assert calls == [("bronze", "distribution_centers")]
        assert list(result.columns) == ["id", "name"]
        assert result["id"].tolist() == ["1", "2"]


class TestEvents:
    def test_run_derives_user_type_and_drops_ingestion_column(
        self, tmp_path, monkeypatch
    ):
        df = pd.DataFrame(
            {
                "id": [1, 2],
                "user_id": [10, None],
                "sequence_number": [1, 2],
                "session_id": ["s1", "s2"],
                "created_at": [
                    pd.Timestamp("2022-01-01"),
                    pd.Timestamp("2022-01-02"),
                ],
                "ip_address": ["1.1.1.1", "2.2.2.2"],
                "city": ["A", "B"],
                "state": ["S", "S"],
                "postal_code": ["1", "2"],
                "browser": ["Chrome", "Safari"],
                "traffic_source": ["Email", "Search"],
                "uri": ["/home", "/cart"],
                "event_type": ["home", "cart"],
                "_ingested_at": [pd.Timestamp("2022-01-01")] * 2,
            }
        )
        monkeypatch.setattr(events, "CLEANED_DATA_DIR", tmp_path)
        calls = _patch_loader(monkeypatch, events, df)

        events.run()

        result = _output(tmp_path, "events.parquet")
        assert calls == [("bronze", "events")]
        assert "_ingested_at" not in result.columns
        assert result["id"].tolist() == ["1", "2"]
        assert result["user_type"].tolist() == ["registered", "guest"]
        assert result.loc[0, "user_id"] == "10"
        assert pd.isna(result.loc[1, "user_id"])


class TestInventoryItems:
    def test_run_computes_available_and_exports_temp_table(
        self, tmp_path, monkeypatch
    ):
        df = pd.DataFrame(
            {
                "id": [1, 2, 3],
                "product_id": ["16898", "16898", "12345"],
                "created_at": [pd.Timestamp("2022-01-01")] * 3,
                "sold_at": [pd.Timestamp("2022-01-02"), pd.NaT, pd.NaT],
                "cost": [10.0, 10.0, 5.0],
                "product_category": ["Tops", "Tops", "Socks"],
                "product_name": ["N1", "N1", "N2"],
                "product_brand": ["B1", "", "B2"],
                "product_retail_price": [20.0, 20.0, 10.0],
                "product_department": ["Men", "Men", "Women"],
                "product_distribution_center_id": [1, 1, 2],
                "product_sku": ["sku1", "sku2", "sku3"],
                "_ingested_at": [pd.Timestamp("2022-01-01")] * 3,
            }
        )
        monkeypatch.setattr(inventory_items, "CLEANED_DATA_DIR", tmp_path)
        calls = _patch_loader(monkeypatch, inventory_items, df)

        inventory_items.run()

        result = _output(tmp_path, "inventory_items.parquet")
        assert calls == [("bronze", "inventory_items")]
        assert "product_sku" not in result.columns
        assert "_ingested_at" not in result.columns
        # available = number of unsold units for the product
        assert result["available"].tolist() == [1, 1, 1]
        assert result.loc[1, "product_brand"] == "N/A"

        temp = _output(tmp_path, "temp.parquet")
        assert set(temp["id"].tolist()) == {"16898"}
        assert "12345" not in temp["id"].tolist()


class TestOrderItems:
    def test_run_drops_dates_and_rounds_sale_price(self, tmp_path, monkeypatch):
        df = pd.DataFrame(
            {
                "id": [1],
                "order_id": [10],
                "user_id": [100],
                "product_id": [1000],
                "inventory_item_id": [5000],
                "status": ["Shipped"],
                "sale_price": [12.346],
                "created_at": [pd.Timestamp("2022-01-01")],
                "shipped_at": [pd.Timestamp("2022-01-02")],
                "delivered_at": [pd.Timestamp("2022-01-03")],
                "returned_at": [pd.NaT],
                "_ingested_at": [pd.Timestamp("2022-01-01")],
            }
        )
        monkeypatch.setattr(order_items, "CLEANED_DATA_DIR", tmp_path)
        calls = _patch_loader(monkeypatch, order_items, df)

        order_items.run()

        result = _output(tmp_path, "order_items.parquet")
        assert calls == [("bronze", "order_items")]
        assert list(result.columns) == [
            "id",
            "order_id",
            "user_id",
            "product_id",
            "inventory_item_id",
            "status",
            "sale_price",
        ]
        assert result.loc[0, "sale_price"] == pytest.approx(12.35)
        assert result["id"].tolist() == ["1"]


class TestOrders:
    def test_run_drops_unused_columns_but_keeps_order_dates(
        self, tmp_path, monkeypatch
    ):
        df = pd.DataFrame(
            {
                "order_id": [1, 2],
                "user_id": [10, 20],
                "status": ["Shipped", "Processing"],
                "created_at": [
                    pd.Timestamp("2022-01-01"),
                    pd.Timestamp("2022-01-02"),
                ],
                "returned_at": [pd.NaT, pd.NaT],
                "shipped_at": [pd.Timestamp("2022-01-02"), pd.NaT],
                "delivered_at": [pd.Timestamp("2022-01-03"), pd.NaT],
                "num_of_item": [1, 2],
                "_ingested_at": [pd.Timestamp("2022-01-01")] * 2,
                "gender": ["M", "F"],
            }
        )
        monkeypatch.setattr(orders, "CLEANED_DATA_DIR", tmp_path)
        calls = _patch_loader(monkeypatch, orders, df)

        orders.run()

        result = _output(tmp_path, "orders.parquet")
        assert calls == [("bronze", "orders")]
        assert "_ingested_at" not in result.columns
        assert "gender" not in result.columns
        assert result["order_id"].tolist() == ["1", "2"]
        assert result["user_id"].tolist() == ["10", "20"]
        assert {"created_at", "shipped_at", "delivered_at", "returned_at"} <= set(
            result.columns
        )


class TestProducts:
    def test_run_fills_missing_names_and_rounds_prices(
        self, tmp_path, monkeypatch
    ):
        df = pd.DataFrame(
            {
                "id": [1, 2],
                "cost": [10.123, 20.0],
                "category": ["A", "B"],
                "name": ["N1", None],
                "brand": [None, "B2"],
                "retail_price": [20.456, 30.0],
                "department": ["Men", "Women"],
                "distribution_center_id": [1, 2],
                "sku": ["s1", "s2"],
                "_ingested_at": [pd.Timestamp("2022-01-01")] * 2,
            }
        )
        monkeypatch.setattr(products, "CLEANED_DATA_DIR", tmp_path)
        calls = _patch_loader(monkeypatch, products, df)

        products.run()

        result = _output(tmp_path, "products.parquet")
        assert calls == [("bronze", "products")]
        assert "sku" not in result.columns
        assert "_ingested_at" not in result.columns
        assert result["name"].tolist() == ["N1", "Unknown"]
        assert result["brand"].tolist() == ["Unknown", "B2"]
        assert result.loc[0, "cost"] == pytest.approx(10.12)
        assert result.loc[0, "retail_price"] == pytest.approx(20.46)
        assert result["id"].tolist() == ["1", "2"]


class TestUsers:
    def test_run_builds_full_name_and_drops_unused_columns(
        self, tmp_path, monkeypatch
    ):
        df = pd.DataFrame(
            {
                "id": [1],
                "first_name": ["Alice"],
                "last_name": ["Smith"],
                "email": ["alice@example.com"],
                "age": [30],
                "gender": ["F"],
                "state": ["CA"],
                "street_address": ["1 Main St"],
                "postal_code": ["12345"],
                "city": ["Los Angeles"],
                "country": ["USA"],
                "traffic_source": ["Email"],
                "created_at": [pd.Timestamp("2022-01-01")],
                "longitude": [1.0],
                "latitude": [2.0],
                "_ingested_at": [pd.Timestamp("2022-01-01")],
            }
        )
        monkeypatch.setattr(users, "CLEANED_DATA_DIR", tmp_path)
        calls = _patch_loader(monkeypatch, users, df)

        users.run()

        result = _output(tmp_path, "users.parquet")
        assert calls == [("bronze", "users")]
        assert result.loc[0, "full_name"] == "Alice Smith"
        assert list(result.columns)[:2] == ["id", "full_name"]
        for column in [
            "first_name",
            "last_name",
            "longitude",
            "latitude",
            "_ingested_at",
        ]:
            assert column not in result.columns


class TestUserInfo:
    def test_run_builds_customer_activity_without_users_file(
        self, tmp_path, monkeypatch
    ):
        orders_df = pd.DataFrame(
            {
                "user_id": ["1", "1", "2"],
                "created_at": [
                    pd.Timestamp("2022-01-01"),
                    pd.Timestamp("2022-01-05"),
                    pd.Timestamp("2022-01-03"),
                ],
            }
        )
        orders_df.to_parquet(tmp_path / "orders.parquet", index=False)

        monkeypatch.setattr(user_info, "CLEANED_DATA_DIR", tmp_path)

        # No users.parquet is written: the derivation must not depend on it.
        user_info.run()

        result = _output(tmp_path, "customer_activity.parquet")
        assert result["user_id"].tolist() == ["1", "2"]
        assert result.loc[0, "first_order_date"] == pd.Timestamp("2022-01-01")
        assert result.loc[0, "last_order_date"] == pd.Timestamp("2022-01-05")
        assert result.loc[0, "days_since_last_order"] == 0
        assert result.loc[1, "days_since_last_order"] == 2

"""Tests for the pure DataFrame transformations in depi_project.cleaning."""

import pandas as pd

from depi_project.cleaning.distribution_centers import clean_distribution_centers
from depi_project.cleaning.events import clean_events
from depi_project.cleaning.inventory_items import clean_inventory_items
from depi_project.cleaning.order_items import clean_order_items
from depi_project.cleaning.orders import clean_orders
from depi_project.cleaning.products import clean_products
from depi_project.cleaning.users import clean_users


def test_clean_distribution_centers_drops_unused_columns():
    df = pd.DataFrame(
        {
            "id": [1],
            "name": ["Center A"],
            "latitude": [1.0],
            "longitude": [2.0],
            "_ingested_at": ["2026-01-01"],
        }
    )

    result = clean_distribution_centers(df)

    assert list(result.columns) == ["id", "name"]
    assert result["id"].dtype == "string"


def test_clean_events_marks_guests_and_registered_users():
    df = pd.DataFrame(
        {
            "id": [1, 2],
            "user_id": [10, None],
            "_ingested_at": ["2026-01-01", "2026-01-01"],
        }
    )

    result = clean_events(df)

    assert "_ingested_at" not in result.columns
    assert result.loc[0, "user_type"] == "registered"
    assert result.loc[1, "user_type"] == "guest"


def test_clean_inventory_items_drops_columns_rounds_prices_and_counts_available():
    df = pd.DataFrame(
        {
            "id": [1, 2],
            "product_id": [10, 10],
            "product_distribution_center_id": [1, 1],
            "product_sku": ["sku-1", "sku-2"],
            "cost": [1.234, 2.347],
            "product_retail_price": [3.456, 4.567],
            "sold_at": [None, pd.Timestamp("2026-01-01")],
            "product_name": ["", "Widget"],
            "_ingested_at": ["2026-01-01", "2026-01-01"],
        }
    )

    result = clean_inventory_items(df)

    assert "product_sku" not in result.columns
    assert "_ingested_at" not in result.columns
    assert result["id"].dtype == "string"
    assert result.loc[0, "cost"] == 1.23
    assert result.loc[1, "cost"] == 2.35
    assert result.loc[0, "product_retail_price"] == 3.46
    assert result.loc[0, "product_name"] == "N/A"
    assert result["available"].tolist() == [1, 1]


def test_clean_order_items_drops_metadata_and_date_columns():
    df = pd.DataFrame(
        {
            "id": [1],
            "order_id": [100],
            "user_id": [200],
            "product_id": [300],
            "inventory_item_id": [400],
            "sale_price": [10.126],
            "status": ["Complete"],
            "created_at": [pd.Timestamp("2026-01-01")],
            "shipped_at": [pd.Timestamp("2026-01-02")],
            "delivered_at": [pd.Timestamp("2026-01-03")],
            "returned_at": [pd.NaT],
            "_ingested_at": ["2026-01-01"],
        }
    )

    result = clean_order_items(df)

    id_cols = ["id", "order_id", "user_id", "product_id", "inventory_item_id"]
    for column in id_cols:
        assert result[column].dtype == "string"
    assert "_ingested_at" not in result.columns
    for column in ["created_at", "shipped_at", "delivered_at", "returned_at"]:
        assert column not in result.columns
    assert result.loc[0, "sale_price"] == 10.13
    assert result.loc[0, "status"] == "Complete"


def test_clean_orders_drops_metadata_and_gender_but_keeps_dates():
    df = pd.DataFrame(
        {
            "order_id": [1],
            "user_id": [2],
            "status": ["Complete"],
            "gender": ["F"],
            "num_of_item": [1],
            "created_at": [pd.Timestamp("2026-01-01")],
            "shipped_at": [pd.Timestamp("2026-01-02")],
            "delivered_at": [pd.Timestamp("2026-01-03")],
            "returned_at": [pd.NaT],
            "_ingested_at": ["2026-01-01"],
        }
    )

    result = clean_orders(df)

    assert result["order_id"].dtype == "string"
    assert result["user_id"].dtype == "string"
    assert "_ingested_at" not in result.columns
    assert "gender" not in result.columns
    assert "created_at" in result.columns
    assert "returned_at" in result.columns
    assert result.loc[0, "status"] == "Complete"


def test_clean_products_fills_missing_text_and_drops_sku():
    df = pd.DataFrame(
        {
            "id": [1],
            "distribution_center_id": [2],
            "name": [None],
            "brand": [None],
            "sku": ["sku-1"],
            "cost": [10.126],
            "retail_price": [20.129],
            "_ingested_at": ["2026-01-01"],
        }
    )

    result = clean_products(df)

    assert result.loc[0, "name"] == "Unknown"
    assert result.loc[0, "brand"] == "Unknown"
    assert "sku" not in result.columns
    assert result.loc[0, "cost"] == 10.13
    assert result.loc[0, "retail_price"] == 20.13


def test_clean_users_builds_full_name_and_drops_source_columns():
    df = pd.DataFrame(
        {
            "id": [1],
            "first_name": ["Ada"],
            "last_name": ["Lovelace"],
            "longitude": [1.0],
            "latitude": [2.0],
            "_ingested_at": ["2026-01-01"],
        }
    )

    result = clean_users(df)

    assert result.loc[0, "full_name"] == "Ada Lovelace"
    assert list(result.columns)[:2] == ["id", "full_name"]
    assert "first_name" not in result.columns
    assert "last_name" not in result.columns

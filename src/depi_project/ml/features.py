from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd

REFERENCE_DATE = pd.Timestamp("2022-06-08", tz="UTC")
FEATURE_CUTOFF = REFERENCE_DATE - pd.Timedelta(days=365)
LABEL_WINDOW_DAYS = 365

TARGET = "is_active"

NUMERIC_FEATURES = [
    "total_orders",
    "total_items",
    "total_revenue",
    "total_profit",
    "avg_order_value",
    "avg_items_per_order",
    "distinct_categories",
    "distinct_departments",
    "avg_retail_price",
    "avg_discount",
    "recency",
    "tenure_days",
    "customer_lifetime_days",
    "orders_last_90d",
    "orders_last_180d",
    "orders_prev_180d",
    "return_rate",
    "cancel_rate",
    "complete_rate",
    "avg_ship_days",
    "avg_delivery_days",
    "n_events",
    "n_sessions",
    "n_distinct_uri",
    "n_browsers",
    "n_traffic_sources",
    "ev_product",
    "ev_department",
    "ev_cart",
    "ev_purchase",
    "ev_cancel",
    "ev_home",
    "ev_last_90d",
    "ev_last_180d",
    "event_recency",
    "account_age_days",
    "cart_rate",
    "purchase_rate",
    "event_cancel_rate",
    "events_per_session",
    "recent_order_share",
    "order_momentum",
    "avg_gap_days",
    "discount_x_items",
]

CATEGORICAL_FEATURES = ["gender", "traffic_source"]

FEATURES = NUMERIC_FEATURES + CATEGORICAL_FEATURES


def _p(path: Path) -> str:
    return path.as_posix()


def build_features(data_dir: Path) -> pd.DataFrame:
    data_dir = Path(data_dir)
    orders = _p(data_dir / "orders.parquet")
    order_items = _p(data_dir / "order_items.parquet")
    products = _p(data_dir / "products.parquet")
    users = _p(data_dir / "users.parquet")
    events = _p(data_dir / "events.parquet")
    activity = _p(data_dir / "customer_activity.parquet")

    cutoff = FEATURE_CUTOFF.isoformat()
    con = duckdb.connect()

    base = con.execute(
        f"""
        WITH oi AS (
            SELECT oi.user_id, oi.order_id, oi.sale_price,
                   p.category, p.department, p.retail_price, p.cost,
                   o.created_at::DATE AS order_date
            FROM read_parquet('{order_items}') oi
            JOIN read_parquet('{orders}') o ON o.order_id = oi.order_id
            LEFT JOIN read_parquet('{products}') p ON p.id = oi.product_id
            WHERE o.created_at < TIMESTAMPTZ '{cutoff}'
        )
        SELECT user_id,
               COUNT(DISTINCT order_id) AS total_orders,
               COUNT(*) AS total_items,
               SUM(sale_price) AS total_revenue,
               SUM(sale_price - cost) AS total_profit,
               SUM(sale_price)::DOUBLE / COUNT(DISTINCT order_id) AS avg_order_value,
               COUNT(*)::DOUBLE / COUNT(DISTINCT order_id) AS avg_items_per_order,
               COUNT(DISTINCT category) AS distinct_categories,
               COUNT(DISTINCT department) AS distinct_departments,
               AVG(retail_price) AS avg_retail_price,
               AVG((retail_price - sale_price) / NULLIF(retail_price, 0)) AS avg_discount,
               MIN(order_date) AS first_order,
               MAX(order_date) AS last_order
        FROM oi
        GROUP BY user_id
        """
    ).df()

    trend = con.execute(
        f"""
        WITH o AS (
            SELECT user_id,
                   CASE WHEN created_at >= TIMESTAMPTZ '{cutoff}' - INTERVAL 90 DAY
                        THEN 1 ELSE 0 END AS w90,
                   CASE WHEN created_at >= TIMESTAMPTZ '{cutoff}' - INTERVAL 180 DAY
                        THEN 1 ELSE 0 END AS w180,
                   CASE WHEN created_at >= TIMESTAMPTZ '{cutoff}' - INTERVAL 360 DAY
                         AND created_at <  TIMESTAMPTZ '{cutoff}' - INTERVAL 180 DAY
                        THEN 1 ELSE 0 END AS wprev
            FROM read_parquet('{orders}')
            WHERE created_at < TIMESTAMPTZ '{cutoff}'
        )
        SELECT user_id,
               SUM(w90) AS orders_last_90d,
               SUM(w180) AS orders_last_180d,
               SUM(wprev) AS orders_prev_180d
        FROM o
        GROUP BY user_id
        """
    ).df()

    status = con.execute(
        f"""
        SELECT user_id,
               AVG(CASE WHEN status = 'Returned' THEN 1.0 ELSE 0.0 END) AS return_rate,
               AVG(CASE WHEN status = 'Cancelled' THEN 1.0 ELSE 0.0 END) AS cancel_rate,
               AVG(CASE WHEN status = 'Complete' THEN 1.0 ELSE 0.0 END) AS complete_rate,
               AVG(EXTRACT(EPOCH FROM (delivered_at - shipped_at)) / 86400.0) AS avg_ship_days,
               AVG(EXTRACT(EPOCH FROM (delivered_at - created_at)) / 86400.0) AS avg_delivery_days
        FROM read_parquet('{orders}')
        WHERE created_at < TIMESTAMPTZ '{cutoff}'
        GROUP BY user_id
        """
    ).df()

    event_agg = con.execute(
        f"""
        WITH e AS (
            SELECT user_id, session_id, event_type, uri, browser, traffic_source, created_at
            FROM read_parquet('{events}')
            WHERE user_id IS NOT NULL AND created_at < TIMESTAMPTZ '{cutoff}'
        )
        SELECT user_id,
               COUNT(*) AS n_events,
               COUNT(DISTINCT session_id) AS n_sessions,
               COUNT(DISTINCT uri) AS n_distinct_uri,
               COUNT(DISTINCT browser) AS n_browsers,
               COUNT(DISTINCT traffic_source) AS n_traffic_sources,
               SUM(CASE WHEN event_type = 'product' THEN 1 ELSE 0 END) AS ev_product,
               SUM(CASE WHEN event_type = 'department' THEN 1 ELSE 0 END) AS ev_department,
               SUM(CASE WHEN event_type = 'cart' THEN 1 ELSE 0 END) AS ev_cart,
               SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS ev_purchase,
               SUM(CASE WHEN event_type = 'cancel' THEN 1 ELSE 0 END) AS ev_cancel,
               SUM(CASE WHEN event_type = 'home' THEN 1 ELSE 0 END) AS ev_home,
               SUM(CASE WHEN created_at >= TIMESTAMPTZ '{cutoff}' - INTERVAL 90 DAY
                        THEN 1 ELSE 0 END) AS ev_last_90d,
               SUM(CASE WHEN created_at >= TIMESTAMPTZ '{cutoff}' - INTERVAL 180 DAY
                        THEN 1 ELSE 0 END) AS ev_last_180d,
               MAX(created_at) AS last_event
        FROM e
        GROUP BY user_id
        """
    ).df()

    user_info = con.execute(
        f"""
        SELECT id AS user_id, age, gender, traffic_source, created_at AS account_created
        FROM read_parquet('{users}')
        """
    ).df()

    activity_info = con.execute(
        f"SELECT user_id, days_since_last_order FROM read_parquet('{activity}')"
    ).df()

    df = (
        base.merge(trend, on="user_id", how="left")
        .merge(status, on="user_id", how="left")
        .merge(event_agg, on="user_id", how="left")
        .merge(user_info, on="user_id", how="left")
        .merge(activity_info, on="user_id", how="left")
    )

    df["recency"] = (FEATURE_CUTOFF - pd.to_datetime(df["last_order"], utc=True)).dt.days
    df["tenure_days"] = (FEATURE_CUTOFF - pd.to_datetime(df["first_order"], utc=True)).dt.days
    df["customer_lifetime_days"] = (
        pd.to_datetime(df["last_order"], utc=True)
        - pd.to_datetime(df["first_order"], utc=True)
    ).dt.days
    df["event_recency"] = (FEATURE_CUTOFF - pd.to_datetime(df["last_event"], utc=True)).dt.days
    df["account_age_days"] = (
        FEATURE_CUTOFF - pd.to_datetime(df["account_created"], utc=True)
    ).dt.days

    df["cart_rate"] = df["ev_cart"] / (df["ev_product"] + 1)
    df["purchase_rate"] = df["ev_purchase"] / (df["ev_cart"] + 1)
    df["event_cancel_rate"] = df["ev_cancel"] / (df["ev_purchase"] + 1)
    df["events_per_session"] = df["n_events"] / (df["n_sessions"] + 1)
    df["recent_order_share"] = df["orders_last_180d"] / (df["total_orders"] + 1)
    df["order_momentum"] = df["orders_last_180d"] - df["orders_prev_180d"]
    df["avg_gap_days"] = df["customer_lifetime_days"] / df["total_orders"]
    df["discount_x_items"] = df["avg_discount"] * df["total_items"]

    df[TARGET] = (df["days_since_last_order"] <= LABEL_WINDOW_DAYS).astype(int)

    df[NUMERIC_FEATURES] = df[NUMERIC_FEATURES].apply(pd.to_numeric, errors="coerce")
    df[CATEGORICAL_FEATURES] = df[CATEGORICAL_FEATURES].fillna("Unknown").astype(str)
    df = df.dropna(subset=[TARGET]).reset_index(drop=True)

    return df[["user_id", *FEATURES, TARGET]]

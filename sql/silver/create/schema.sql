-- Silver layer schema (PostgreSQL).
--
-- The ETL loader (src/depi_project/etl/silver/loader.py) performs a full
-- refresh: it deletes every row and appends the cleaned DataFrame. Primary
-- keys below match the columns the loader uses for deduplication.
--
-- customer_activity and customer_reviews are not loaded by the current ETL,
-- but they are kept because they belong to the Silver layer.

CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE IF NOT EXISTS silver.distribution_centers (
    id TEXT PRIMARY KEY,
    name TEXT
);

CREATE TABLE IF NOT EXISTS silver.users (
    id TEXT PRIMARY KEY,
    full_name TEXT,
    email TEXT,
    age BIGINT,
    gender TEXT,
    state TEXT,
    street_address TEXT,
    postal_code TEXT,
    city TEXT,
    country TEXT,
    traffic_source TEXT,
    created_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS silver.products (
    id TEXT PRIMARY KEY,
    cost DOUBLE PRECISION,
    category TEXT,
    name TEXT,
    brand TEXT,
    retail_price DOUBLE PRECISION,
    department TEXT,
    distribution_center_id TEXT
);

CREATE TABLE IF NOT EXISTS silver.inventory_items (
    id TEXT PRIMARY KEY,
    product_id TEXT,
    created_at TIMESTAMPTZ,
    sold_at TIMESTAMPTZ,
    cost DOUBLE PRECISION,
    product_category TEXT,
    product_name TEXT,
    product_brand TEXT,
    product_retail_price DOUBLE PRECISION,
    product_department TEXT,
    product_distribution_center_id TEXT,
    available BIGINT
);

CREATE TABLE IF NOT EXISTS silver.orders (
    order_id TEXT PRIMARY KEY,
    user_id TEXT,
    status TEXT,
    created_at TIMESTAMPTZ,
    returned_at TIMESTAMPTZ,
    shipped_at TIMESTAMPTZ,
    delivered_at TIMESTAMPTZ,
    num_of_item BIGINT
);

CREATE TABLE IF NOT EXISTS silver.order_items (
    id TEXT PRIMARY KEY,
    order_id TEXT,
    user_id TEXT,
    product_id TEXT,
    inventory_item_id TEXT,
    status TEXT,
    sale_price DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS silver.events (
    id TEXT PRIMARY KEY,
    user_id TEXT,
    sequence_number BIGINT,
    session_id TEXT,
    created_at TIMESTAMPTZ,
    ip_address TEXT,
    city TEXT,
    state TEXT,
    postal_code TEXT,
    browser TEXT,
    traffic_source TEXT,
    uri TEXT,
    event_type TEXT,
    user_type TEXT
);

-- Derived table that is not part of the current ETL load.
CREATE TABLE IF NOT EXISTS silver.customer_activity (
    user_id TEXT PRIMARY KEY,
    first_order_date TIMESTAMPTZ,
    last_order_date TIMESTAMPTZ,
    days_since_last_order BIGINT
);

-- Not part of the current ETL load.
CREATE TABLE IF NOT EXISTS silver.customer_reviews (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    order_item_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    rating INTEGER NOT NULL CHECK (rating BETWEEN 1 AND 5),
    title TEXT NOT NULL,
    review_text TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_customer_reviews_order_id
    ON silver.customer_reviews (order_id);
CREATE INDEX IF NOT EXISTS idx_customer_reviews_user_id
    ON silver.customer_reviews (user_id);
CREATE INDEX IF NOT EXISTS idx_customer_reviews_product_id
    ON silver.customer_reviews (product_id);

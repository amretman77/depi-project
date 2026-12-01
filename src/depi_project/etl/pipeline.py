"""Simple ETL pipeline: Extract -> Transform -> Load.

Each stage delegates to the module that owns that responsibility. This keeps
the pipeline easy to read and ready to be called from Airflow later.
"""

from depi_project.cleaning.distribution_centers import clean_distribution_centers
from depi_project.cleaning.events import clean_events
from depi_project.cleaning.inventory_items import clean_inventory_items
from depi_project.cleaning.order_items import clean_order_items
from depi_project.cleaning.orders import clean_orders
from depi_project.cleaning.products import clean_products
from depi_project.cleaning.users import clean_users
from depi_project.etl.bronze.loader import load_table
from depi_project.etl.silver.loader import LOAD_ORDER, load_all

TRANSFORMERS = {
    "distribution_centers": clean_distribution_centers,
    "users": clean_users,
    "products": clean_products,
    "inventory_items": clean_inventory_items,
    "orders": clean_orders,
    "order_items": clean_order_items,
    "events": clean_events,
}


def extract_all():
    """Read every Bronze table and return the raw DataFrames."""
    return {table: load_table("bronze", table) for table in LOAD_ORDER}


def transform_all(raw_data):
    """Apply each table's cleaning function to its raw DataFrame."""
    return {table: TRANSFORMERS[table](df) for table, df in raw_data.items()}


def run_pipeline():
    """Run the full Extract -> Transform -> Load pipeline."""
    raw_data = extract_all()
    cleaned_data = transform_all(raw_data)
    load_all(cleaned_data)


if __name__ == "__main__":
    run_pipeline()

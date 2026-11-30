from depi_project.cleaning import (
    distribution_centers,
    events,
    inventory_items,
    order_items,
    orders,
    products,
    users,
)


def run_all():
    distribution_centers.run()
    users.run()
    products.run()
    inventory_items.run()
    orders.run()
    order_items.run()
    events.run()


if __name__ == "__main__":
    run_all()

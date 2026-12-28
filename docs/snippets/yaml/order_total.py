"""The total of an order, which orders_with_items.yaml calls."""


def add_up(context, items):
    return round(sum(item["amount"] for item in items), 2)

"""The recorded orders of a database table, each packed by one packer, builder API.

Needs the postgres extra, a database (odctl up postgres), and the table that
orders_to_database.py writes.
Run it with: python queried_orders.py
"""

from datetime import datetime, timezone

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(
    sim_id="Shop",
    factor=0,
    random_seed=42,
    # The moment that is second 0 of the run
    logical_start_time=datetime(2027, 1, 4, 9, tzinfo=timezone.utc),
)
app.add_resource("packers", current_cap=1, max_cap=2)
app.add_service("packing", dist="triangular", low=1, mode=2, high=3)

# --8<-- [start:query]
# The orders of one day, by the time they were placed
app.add_arrival_replay(
    "queried",
    dsn="postgresql://user:password@127.0.0.1:5432/odctl",
    query=(
        "SELECT placed_at, order_id, items FROM orders "
        "WHERE placed_at::date = '2027-01-04' ORDER BY placed_at"
    ),
    time="placed_at",
    unit="timestamp",
    spawn="pack",
)
# --8<-- [end:query]


@app.task(service_id="packing", resource_id="packers")
def pack(task_id, context, entity):
    # The recorded fields, carried by each order
    order = entity.attributes
    return {
        "event_type": "order_packed",
        "order_id": order["order_id"],
        "items": order["items"],
    }


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=120)

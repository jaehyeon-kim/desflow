"""A shop that updates the row of an order when it is shipped, builder API.

Needs the postgres extra, a database (odctl up postgres) and a table: CREATE TABLE
orders (order_id INT PRIMARY KEY, event_type TEXT);

Run it with: python postgres_upsert.py
See its records first: desflow run postgres_upsert.py --sample 5
"""

from desflow import PostgresEgress, SimulationContext

dsn = "postgresql://user:password@127.0.0.1:5432/odctl"

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=5)
app.add_service("packing", dist="constant", value=1.5)
app.add_service("shipping", dist="constant", value=5)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")

# --8<-- [start:postgres-upsert]
app.add_egress(PostgresEgress(dsn, table_name="orders", upsert_keys=["order_id"]))
# --8<-- [end:postgres-upsert]


@app.task(service_id="packing", resource_id="packers", next="ship_order")
def pack_order(task_id):
    return {"event_type": "order_packed", "order_id": task_id + 1}


@app.task(service_id="shipping")
def ship_order(task_id):
    return {"event_type": "order_shipped", "order_id": task_id + 1}


if __name__ == "__main__":
    app.run(until=60)
    print("Lost records:", app.env.lost_records)

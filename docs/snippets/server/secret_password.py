"""A shop that writes to a PostgreSQL whose password is a secret of the server."""

import os

from desflow import PostgresEgress, SimulationContext

app = SimulationContext(sim_id="Shop").add_arrival(
    "orders", dist="exponential", rate=0.5, spawn="take_order"
)
# --8<-- [start:egress]
app.add_egress(
    PostgresEgress(
        "postgresql://shop@db.example.com:5432/shop",
        password=os.environ["SHOP_DB_PASSWORD"],
        table_name="orders",
    )
)
# --8<-- [end:egress]


@app.task()
def take_order(task_id):
    return {"status": "taken"}

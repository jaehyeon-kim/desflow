"""A shop that is changed by new rows of a PostgreSQL table, builder API.

Needs the postgres extra and a database: odctl up postgres. Runs for a minute in real
time.

Run it with: python postgres_ingress.py
"""

from desflow import ConsoleEgress, PostgresIngress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=5)
app.add_service("packing", dist="constant", value=1.5)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
app.with_stats("minimal", interval=5)
app.add_egress(ConsoleEgress(format="json"))

# --8<-- [start:postgres-ingress]
# Applies new rows (path, value) of simulation_params, checking every 2 seconds
app.add_ingress(
    PostgresIngress(
        "postgresql://user:password@127.0.0.1:5432/odctl",
        table_name="simulation_params",
        poll_interval=2.0,
    )
)
# --8<-- [end:postgres-ingress]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed", "order_id": task_id + 1}


if __name__ == "__main__":
    app.run(until=60)

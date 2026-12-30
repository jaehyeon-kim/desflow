"""A shop that gets two more packers after 10 real seconds, builder API.

Needs nothing else. Runs for a minute in real time.

Run it with: python local_ingress.py
"""

from desflow import ConsoleEgress, LocalIngress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=5)
app.add_service("packing", dist="constant", value=1.5)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
app.with_stats("minimal", interval=5)
app.add_egress(ConsoleEgress(format="json"))

# --8<-- [start:local-ingress]
# 10 wall-clock seconds after the start, set the packers capacity to 3
app.add_ingress(
    LocalIngress(schedule=[(10.0, "Shop.resources.packers.current_cap", 3)])
)
# --8<-- [end:local-ingress]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed", "order_id": task_id + 1}


if __name__ == "__main__":
    app.run(until=60)

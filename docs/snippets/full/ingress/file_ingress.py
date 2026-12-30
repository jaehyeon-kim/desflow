"""A shop that you change through a text file while it runs, builder API.

Write Shop.resources.packers.current_cap: 3 into params.yaml, in the folder you start
it from. Runs for a minute in real time.

Run it with: python file_ingress.py
"""

from desflow import ConsoleEgress, FileIngress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=1, random_seed=42)
app.add_resource("packers", current_cap=1, max_cap=5)
app.add_service("packing", dist="constant", value=1.5)
# An order every 2 seconds on average
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
app.with_stats("minimal", interval=5)
app.add_egress(ConsoleEgress(format="json"))

# --8<-- [start:file-ingress]
# Applies an entry of params.yaml when it first appears or its value changes
app.add_ingress(FileIngress("params.yaml", poll=1.0))
# --8<-- [end:file-ingress]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed", "order_id": task_id + 1}


if __name__ == "__main__":
    app.run(until=60)

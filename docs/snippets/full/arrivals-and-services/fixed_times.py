"""A shop without any randomness, builder API: an order every 2 seconds, and each is
packed in 3.

Run it with: python fixed_times.py
"""

from desflow import ConsoleEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=2, max_cap=5)
app.add_arrival("orders", dist="constant", value=2, spawn="pack")
# --8<-- [start:fixed]
# Every order takes exactly 3 seconds
app.add_service("packing", dist="constant", value=3)
# --8<-- [end:fixed]


@app.task(service_id="packing", resource_id="packers")
def pack(task_id):
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    app.add_egress(ConsoleEgress(format="json"))
    app.run(until=20)

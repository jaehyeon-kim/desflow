"""The Test an Alert page, builder form: ten minutes of a shop, with a rush of
orders from 300 to 360 seconds.

Run it with: python rush_builder.py
"""

from desflow import JsonlStorageEgress, SimulationContext

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=7)
    .add_resource("packers", current_cap=3, max_cap=5)
    .add_service("packing", dist="constant", value=1.5)
    .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
)

# --8<-- [start:rush]
# The rush: three times as many orders from 300 seconds, and a label says so
app.add_step(
    at=300,
    path="Shop.arrival.orders.rate",
    value=1.5,
    record={"fault": "order_surge", "phase": "start"},
)
# The end of the rush, with a label too
app.add_step(
    at=360,
    path="Shop.arrival.orders.rate",
    value=0.5,
    record={"fault": "order_surge", "phase": "end"},
)

# What your alert reads: the events, with no label
app.add_egress(JsonlStorageEgress(default_path="data/events.jsonl"), when="events")
# The truth: when the rush began and ended
app.add_egress(JsonlStorageEgress(default_path="labels/labels.jsonl"), when="labels")
# --8<-- [end:rush]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    """Packs one order."""
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    app.run(until="10 min")

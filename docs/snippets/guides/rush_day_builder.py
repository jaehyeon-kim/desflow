"""The Test an Alert page, builder form: a day of the shop with many rushes of
orders, at random times.

Run it with: python rush_day_builder.py
"""

from desflow import DistributionConfig, JsonlStorageEgress, SimulationContext

app = (
    SimulationContext(sim_id="Shop", factor=0, random_seed=7)
    .add_resource("packers", current_cap=3, max_cap=5)
    .add_service("packing", dist="constant", value=1.5)
    .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")
)

# --8<-- [start:incident]
app.add_incident(
    "order_surge",
    targets=["Shop.arrival.orders"],
    factor=0.333,  # a third of the time between two orders, so three times as many
    every=DistributionConfig(dist="exponential", mean="1 h"),
    lasts=DistributionConfig(dist="constant", value="1 min"),
    record={"fault": "order_surge"},
)
# --8<-- [end:incident]

# What your alert reads: the events, with no label
app.add_egress(JsonlStorageEgress(default_path="data/events.jsonl"), when="events")
# The truth: when each rush began and ended
app.add_egress(JsonlStorageEgress(default_path="labels/labels.jsonl"), when="labels")


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    """Packs one order."""
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    app.run(until="24 h")

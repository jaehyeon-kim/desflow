"""Labels, builder API: what a scenario changed, and why, in a file of their own.

Needs the parquet extra, which holds the file writers.
Run it with: python ground_truth.py
"""

from desflow import ConsoleEgress, JsonlStorageEgress, SimulationContext

app = SimulationContext(sim_id="Shop", factor=0, random_seed=42)
app.add_resource("packers", current_cap=2, max_cap=5)
app.add_service("packing", dist="constant", value=1.5)
app.add_arrival("orders", dist="exponential", rate=0.5, spawn="pack_order")

# --8<-- [start:record]
# Changes the rate and publishes a ground-truth record of the change
app.add_step(
    30,
    path="Shop.arrival.orders.rate",
    value=1.5,
    record={"fault": "order_surge", "cause": "flash sale"},
)
# A record with no change, such as a fault planted outside the model
app.add_step(45, record={"fault": "label_printer_offline"})
# --8<-- [end:record]


@app.task(service_id="packing", resource_id="packers")
def pack_order(task_id):
    return {"event_type": "order_packed"}


if __name__ == "__main__":
    # --8<-- [start:sinks]
    # The data under test: events and telemetry, and no label
    app.add_egress(ConsoleEgress(format="json"))
    # The labels only, for a scorer that checks what a detector found
    app.add_egress(
        JsonlStorageEgress(default_path="labels/labels.jsonl"), when="labels"
    )
    # --8<-- [end:sinks]
    app.run(until="1 min")

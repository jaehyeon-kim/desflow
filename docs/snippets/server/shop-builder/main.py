"""The shop that the Server pages upload, builder API. An order comes every 2
seconds on average, and two packers take 3 seconds on average to pack one. factor=1
runs it in real time, so there is time to watch it and change it."""

from desflow import JsonlStorageEgress, SimulationContext

app = (
    SimulationContext(sim_id="Shop", factor=1)
    .add_resource("packers", current_cap=2, max_cap=5)
    .add_service("packing", dist="normal", mean=3, std=0.5)
    .add_arrival("orders", dist="exponential", rate=0.5, spawn="pack")
    # A file in the run's working folder, which the server stores with the run
    .add_egress(JsonlStorageEgress(default_path="out/events.jsonl"))
)


@app.task(service_id="packing", resource_id="packers")
def pack(task_id):
    return {"event_type": "order_packed"}
